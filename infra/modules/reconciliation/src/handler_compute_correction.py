"""Step Functions state 1 — FAIL 범위 재계산 + Settlement 발행.

입력(detect가 전달): ``run_id, store_id, ingredient_id, window_start, window_end,
safe_cutoff_hint``.
출력: ``{settled, store_id, ingredient_id, new_settled_sequence, new_version, run_id}``.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import boto3

from recon import correction, ops_writer, settlement_pub, sql, windows
from recon.athena import run_query
from recon.config import Config


def handler(event, context):  # noqa: ANN001, ARG001
    cfg = Config.from_env()
    run_id = event["run_id"]
    store_id = event["store_id"]
    ingredient_id = event["ingredient_id"]
    w_start = datetime.fromisoformat(event["window_start"])
    w_end = datetime.fromisoformat(event["window_end"])
    now = datetime.now(UTC)

    ddb = boto3.client("dynamodb")
    cur_seq, cur_ver = _current_settlement(
        ddb, cfg.recon_table, store_id, ingredient_id
    )

    athena = boto3.client("athena")
    rows = run_query(
        athena,
        query=sql.build_targeted_query(
            database=cfg.glue_database,
            table=cfg.bronze_table,
            store_id=store_id,
            ingredient_id=ingredient_id,
            partitions=windows.kst_date_tuples(
                w_start - timedelta(days=cfg.targeted_lookback_days), w_end
            ),
            after_sequence=cur_seq,
        ),
        workgroup=cfg.athena_workgroup,
        output_location=cfg.athena_output,
    )
    result = correction.compute(
        correction.parse_targeted_rows(rows),
        current_settled_sequence=cur_seq,
        current_settlement_version=cur_ver,
    )

    s3 = boto3.client("s3")
    if not result.settled:
        ops_writer.write_jsonl(
            s3,
            cfg.lake_bucket,
            ops_writer.anomaly_key(
                run_id,
                w_start,
                store_id=store_id,
                ingredient_id=ingredient_id,
            ),
            [
                ops_writer.anomaly_doc(
                    run_id=run_id,
                    detected_at=now,
                    store_id=store_id,
                    ingredient_id=ingredient_id,
                    window_start=w_start,
                    anomaly_type="UNRESOLVED_GAP",
                    reasons=[result.reason or "no_contiguous_progress"],
                    observed=event.get("observed"),
                    expected=event.get("expected"),
                    safe_cutoff_hint=event.get("safe_cutoff_hint"),
                    escalate=True,
                )
            ],
        )
        return {
            "settled": False,
            "run_id": run_id,
            "store_id": store_id,
            "ingredient_id": ingredient_id,
            "reason": result.reason,
        }

    emitted_at = now.isoformat()
    message = settlement_pub.build_message(
        store_id=store_id,
        ingredient_id=ingredient_id,
        settled_sequence=result.new_settled_sequence,
        settled_quantity=result.new_settled_quantity,
        settlement_version=result.new_settlement_version,
        settled_at=emitted_at,
        reconciliation_run_id=run_id,
    )
    settlement_pub.publish(boto3.client("kinesis"), cfg.settlement_stream, message)

    ops_writer.write_jsonl(
        s3,
        cfg.lake_bucket,
        ops_writer.settlement_history_key(
            run_id,
            w_start,
            store_id=store_id,
            ingredient_id=ingredient_id,
        ),
        [
            ops_writer.settlement_history_doc(
                run_id=run_id,
                emitted_at=emitted_at,
                store_id=store_id,
                ingredient_id=ingredient_id,
                prev_settled_sequence=cur_seq,
                prev_settlement_version=cur_ver,
                result=result,
            )
        ],
    )

    return {
        "settled": True,
        "run_id": run_id,
        "store_id": store_id,
        "ingredient_id": ingredient_id,
        "new_settled_sequence": result.new_settled_sequence,
        "new_version": result.new_settlement_version,
        "window_start": event["window_start"],
    }


def _current_settlement(
    ddb, table: str, store_id: str, ingredient_id: str
) -> tuple[int, int]:
    resp = ddb.get_item(
        TableName=table,
        Key={
            "PK": {"S": f"STORE#{store_id}"},
            "SK": {"S": f"INGREDIENT#{ingredient_id}"},
        },
        ProjectionExpression="settled_sequence, settlement_version",
    )
    item = resp.get("Item") or {}
    seq = int(item["settled_sequence"]["N"]) if "settled_sequence" in item else 0
    ver = (
        int(item["settlement_version"]["N"]) if "settlement_version" in item else 0
    )
    return seq, ver
