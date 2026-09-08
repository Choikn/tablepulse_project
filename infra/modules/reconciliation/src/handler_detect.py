"""EventBridge Scheduler(5분) 타깃. 닫힌 UTC 5분 window 하나를 검사한다.

흐름: target window 선택 → Athena Bronze count → DynamoDB Flink RECON 조회 →
Transport/Accounting/Sequence 판정 → ops/reconciliation_result/ 기록 →
FAIL 이면 키별 anomaly 기록 + Step Functions(Targeted Settlement) 시작.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime

import boto3

from recon import bronze_counts, compare, flink_meta, ops_writer, sql, windows
from recon.athena import run_query
from recon.config import Config

_INVENTORY_EVENT_TYPES = ("inventory_consumed", "inventory_received")


def handler(event, context):  # noqa: ANN001, ARG001
    cfg = Config.from_env()
    now = datetime.now(UTC)
    w_start = windows.target_window_start(now, cfg.target_lag_minutes)
    w_end = windows.window_end(w_start)
    run_id = f"recon-{w_start:%Y%m%dT%H%M}-{uuid.uuid4().hex[:8]}"

    athena = boto3.client("athena")
    rows = run_query(
        athena,
        query=sql.build_count_query(
            database=cfg.glue_database,
            table=cfg.bronze_table,
            event_types=_INVENTORY_EVENT_TYPES,
            partitions=windows.kst_partition_tuples(w_start, w_end),
            w_start=w_start,
            w_end=w_end,
        ),
        workgroup=cfg.athena_workgroup,
        output_location=cfg.athena_output,
    )
    bronze = bronze_counts.parse_count_rows(rows)

    ddb = boto3.client("dynamodb")
    flink = flink_meta.fetch_window_rows(
        ddb, cfg.recon_table, windows.window_sk(w_start)
    )

    outcome = compare.evaluate(bronze, flink)

    s3 = boto3.client("s3")
    ops_writer.write_jsonl(
        s3,
        cfg.lake_bucket,
        ops_writer.recon_result_key(run_id, w_start),
        [
            ops_writer.reconciliation_result_doc(
                run_id=run_id,
                phase="detect",
                window_start=w_start,
                window_end=w_end,
                checked_at=now,
                outcome=outcome,
            )
        ],
    )

    started: list[str] = []
    if outcome.status == compare.FAIL:
        sfn = boto3.client("stepfunctions")
        for kr in outcome.keys:
            if not kr.failed:
                continue
            ops_writer.write_jsonl(
                s3,
                cfg.lake_bucket,
                ops_writer.anomaly_key(
                    run_id,
                    w_start,
                    store_id=kr.store_id,
                    ingredient_id=kr.ingredient_id,
                ),
                [
                    ops_writer.anomaly_doc(
                        run_id=run_id,
                        detected_at=now,
                        store_id=kr.store_id,
                        ingredient_id=kr.ingredient_id,
                        window_start=w_start,
                        anomaly_type=_anomaly_type(kr),
                        reasons=kr.reasons,
                        observed=_observed(kr),
                        expected={"transport": "bronze_raw == flink_raw", "gaps": 0},
                        safe_cutoff_hint=kr.safe_cutoff_hint,
                    )
                ],
            )
            execution = sfn.start_execution(
                stateMachineArn=cfg.state_machine_arn,
                name=_execution_name(run_id, kr),
                input=json.dumps(
                    {
                        "run_id": run_id,
                        "store_id": kr.store_id,
                        "ingredient_id": kr.ingredient_id,
                        "window_start": w_start.isoformat(),
                        "window_end": w_end.isoformat(),
                        "safe_cutoff_hint": kr.safe_cutoff_hint,
                        "observed": _observed(kr),
                        "expected": {
                            "transport": "bronze_raw == flink_raw",
                            "gaps": 0,
                        },
                        "reasons": kr.reasons,
                    }
                ),
            )
            started.append(execution["executionArn"])

    return {
        "run_id": run_id,
        "status": outcome.status,
        "window_start": w_start.isoformat(),
        "failed_keys": [
            f"{kr.store_id}/{kr.ingredient_id}"
            for kr in outcome.keys
            if kr.failed
        ],
        "settlements_started": started,
    }


def _anomaly_type(kr: compare.KeyResult) -> str:
    if not kr.transport_ok and any("missing_key" in r for r in kr.reasons):
        return "MISSING_KEY"
    if not kr.transport_ok:
        return "TRANSPORT_MISMATCH"
    if not kr.accounting_ok:
        return "ACCOUNTING_MISMATCH"
    return "UNRESOLVED_GAP"


def _observed(kr: compare.KeyResult) -> dict:
    return {
        "bronze_raw_record_count": kr.bronze.raw_record_count if kr.bronze else None,
        "flink_raw_source_count": kr.flink.raw_source_count if kr.flink else None,
        "flink_accounted_count": kr.flink.accounted_count if kr.flink else None,
        "flink_unresolved_gap_count": (
            kr.flink.unresolved_gap_count if kr.flink else None
        ),
    }


def _execution_name(run_id: str, kr: compare.KeyResult) -> str:
    raw = f"{run_id}-{kr.store_id}-{kr.ingredient_id}"
    safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in raw)
    return safe[:80]
