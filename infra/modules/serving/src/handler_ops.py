"""GET /api/ops/traceability — 운영자(Admin) System Traceability 뷰.

컴포넌트 상태(CloudWatch) + 5-Min Settlement Timeline + Anomaly 복구 흐름.
데이터 소스는 CloudWatch 메트릭 + S3 ``ops/`` JSONL (Step Functions API 불필요).

간단 인증: ``OPS_API_KEY`` env가 설정돼 있으면 요청 헤더 ``x-api-key`` 와 일치해야 함.
"""

from __future__ import annotations

import json
import os
import time

import boto3

from serving import ops, ops_projection
from serving.clients import load_reference
from serving.cloudwatch import component_health
from serving.opsstore import latest_bronze_object, load_ops

_S3 = None
_CW = None
_DDB = None
_REFERENCE = None
_REFERENCE_TS = 0.0
_REFERENCE_TTL = 300.0


def _env() -> dict:
    e = os.environ
    return {
        "lake_bucket": e["LAKE_BUCKET"],
        "store_id": e.get("STORE_ID", "STORE-001"),
        "reference_key": e.get("REFERENCE_KEY", "reference/serving/current.json"),
        "api_id": e.get("API_ID", ""),
        "kinesis_stream": e.get("EVENTS_STREAM_NAME", ""),
        "settlement_stream": e.get("SETTLEMENT_STREAM_NAME", ""),
        "firehose_stream": e.get("FIREHOSE_STREAM_NAME", ""),
        "flink_app": e.get("FLINK_APPLICATION_NAME", ""),
        "ddb_table": e["REALTIME_TABLE_NAME"],
        "lookback_days": int(e.get("OPS_LOOKBACK_DAYS", "2")),
        "api_key": e.get("OPS_API_KEY", ""),
    }


def _response(status: int, body: dict) -> dict:
    return {
        "statusCode": status,
        "headers": {
            "content-type": "application/json; charset=utf-8",
            "cache-control": "no-store",
        },
        "body": json.dumps(body, ensure_ascii=False),
    }


def _authorized(event, cfg) -> bool:
    if not cfg["api_key"]:
        return True
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    return headers.get("x-api-key") == cfg["api_key"]


def _reference(cfg: dict) -> dict:
    global _REFERENCE, _REFERENCE_TS
    now = time.monotonic()
    if _REFERENCE is None or now - _REFERENCE_TS > _REFERENCE_TTL:
        _REFERENCE = load_reference(
            _S3,
            cfg["lake_bucket"],
            cfg["reference_key"],
        )
        _REFERENCE_TS = now
    return _REFERENCE


def handler(event, context):  # noqa: ANN001, ARG001
    global _S3, _CW, _DDB
    cfg = _env()
    if not _authorized(event, cfg):
        return _response(401, {"error": "unauthorized"})

    if _S3 is None:
        _S3 = boto3.client("s3")
    if _CW is None:
        _CW = boto3.client("cloudwatch")
    if _DDB is None:
        _DDB = boto3.client("dynamodb")

    # 컴포넌트 상태 (실패해도 뷰는 반환)
    try:
        components = component_health(
            _CW,
            api_id=cfg["api_id"],
            kinesis_stream=cfg["kinesis_stream"],
            settlement_stream=cfg["settlement_stream"],
            firehose_stream=cfg["firehose_stream"],
            flink_app=cfg["flink_app"],
            ddb_table=cfg["ddb_table"],
        )
    except Exception as exc:  # noqa: BLE001
        components = {"error": str(exc)[:200]}

    docs = load_ops(_S3, cfg["lake_bucket"], lookback_days=cfg["lookback_days"])
    try:
        bronze_s3 = latest_bronze_object(_S3, cfg["lake_bucket"])
    except Exception as exc:  # noqa: BLE001
        bronze_s3 = {"status": "unknown", "error": str(exc)[:200]}
    try:
        serving_state = ops_projection.load_serving_state(
            _DDB,
            cfg["ddb_table"],
            cfg["store_id"],
            reference=_reference(cfg),
        )
    except Exception as exc:  # noqa: BLE001
        serving_state = {"status": "unknown", "error": str(exc)[:200]}
    recon = docs["reconciliation_result"]
    anomalies = docs["data_quality_anomaly"]
    settlements = docs["settlement_history"]
    processing_runs = docs["processing_run"]

    body = {
        "components": components,
        "bronze_s3": bronze_s3,
        "serving_state": serving_state,
        "batch": ops.summarize_batch_runs(processing_runs),
        "reconciliation": ops.summarize_reconciliation(recon),
        "settlement_timeline": ops.build_settlement_timeline(
            settlements, recon, anomalies
        ),
        "anomaly_recoveries": ops.build_anomaly_recoveries(
            anomalies, settlements, recon
        ),
        "_meta": {
            "lookback_days": cfg["lookback_days"],
            "ops_docs": {
                "processing_run": len(processing_runs),
                "reconciliation_result": len(recon),
                "data_quality_anomaly": len(anomalies),
                "settlement_history": len(settlements),
            },
        },
    }
    return _response(200, body)
