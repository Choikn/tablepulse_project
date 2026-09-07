"""GET /api/dashboard — 점주 대시보드 데이터.

DynamoDB realtime projection(Query PK=STORE#<store_id>) + S3 reference JSON을 읽어
Decision Layer v1 값(품절 위험/발주 추천)을 계산해 내려준다. VPC/PostgreSQL 불필요.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import boto3

from serving import decision, dynamo
from serving.clients import load_reference
from serving.config import Config

_CFG: Config | None = None
_DDB = None
_S3 = None
_REFERENCE: dict | None = None
_REFERENCE_TS = 0.0
_REFERENCE_TTL = 300.0


def _cfg() -> Config:
    global _CFG
    if _CFG is None:
        _CFG = Config.from_env()
    return _CFG


def _reference(cfg: Config) -> dict:
    """reference JSON은 5분 캐시 (Lambda 웜 컨테이너 재사용)."""
    global _REFERENCE, _REFERENCE_TS, _S3
    now = datetime.now(UTC).timestamp()
    if _REFERENCE is None or now - _REFERENCE_TS > _REFERENCE_TTL:
        if _S3 is None:
            _S3 = boto3.client("s3")
        _REFERENCE = load_reference(_S3, cfg.lake_bucket, cfg.reference_key)
        _REFERENCE_TS = now
    return _REFERENCE


def _response(status: int, body: dict) -> dict:
    return {
        "statusCode": status,
        "headers": {
            "content-type": "application/json; charset=utf-8",
            "cache-control": "no-store",
        },
        "body": json.dumps(body, ensure_ascii=False),
    }


def handler(event, context):  # noqa: ANN001, ARG001
    global _DDB
    cfg = _cfg()
    if _DDB is None:
        _DDB = boto3.client("dynamodb")

    resp = _DDB.query(
        TableName=cfg.realtime_table,
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={":pk": {"S": f"STORE#{cfg.store_id}"}},
    )
    items = resp.get("Items", [])
    while "LastEvaluatedKey" in resp:
        resp = _DDB.query(
            TableName=cfg.realtime_table,
            KeyConditionExpression="PK = :pk",
            ExpressionAttributeValues={":pk": {"S": f"STORE#{cfg.store_id}"}},
            ExclusiveStartKey=resp["LastEvaluatedKey"],
        )
        items.extend(resp.get("Items", []))

    parsed = dynamo.parse_store_items(items)
    reference = _reference(cfg)
    body = decision.build_dashboard(
        cfg.store_id, parsed, reference, datetime.now(UTC)
    )
    return _response(200, body)
