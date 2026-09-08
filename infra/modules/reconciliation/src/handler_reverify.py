"""Step Functions state 3 — Wait 후 Flink가 settlement를 반영했는지 재검증.

입력(compute_correction 출력): ``settled, run_id, store_id, ingredient_id,
new_settled_sequence, new_version``.
출력: ``{resolved: bool}`` — SFN Choice가 Succeed / Fail 분기.
"""

from __future__ import annotations

from datetime import UTC, datetime

import boto3

from recon import ops_writer
from recon.config import Config


def handler(event, context):  # noqa: ANN001, ARG001
    cfg = Config.from_env()
    now = datetime.now(UTC)
    run_id = event["run_id"]
    store_id = event["store_id"]
    ingredient_id = event["ingredient_id"]

    if not event.get("settled"):
        return {"resolved": False, "reason": "not_settled"}

    expected_seq = int(event["new_settled_sequence"])
    expected_ver = int(event["new_version"])

    ddb = boto3.client("dynamodb")
    resp = ddb.get_item(
        TableName=cfg.recon_table,
        Key={
            "PK": {"S": f"STORE#{store_id}"},
            "SK": {"S": f"INGREDIENT#{ingredient_id}"},
        },
        ProjectionExpression="settled_sequence, settlement_version",
        ConsistentRead=True,
    )
    item = resp.get("Item") or {}
    obs_seq = int(item["settled_sequence"]["N"]) if "settled_sequence" in item else -1
    obs_ver = (
        int(item["settlement_version"]["N"]) if "settlement_version" in item else -1
    )
    resolved = obs_seq >= expected_seq and obs_ver >= expected_ver

    s3 = boto3.client("s3")
    ops_writer.write_jsonl(
        s3,
        cfg.lake_bucket,
        ops_writer.recon_result_key(
            f"{run_id}-verify",
            now,
            store_id=store_id,
            ingredient_id=ingredient_id,
        ),
        [
            ops_writer.verify_result_doc(
                run_id=run_id,
                store_id=store_id,
                ingredient_id=ingredient_id,
                checked_at=now,
                resolved=resolved,
                expected_sequence=expected_seq,
                expected_version=expected_ver,
                observed_sequence=obs_seq,
                observed_version=obs_ver,
            )
        ],
    )

    if not resolved:
        w_start = datetime.fromisoformat(
            event.get("window_start", now.isoformat())
        )
        ops_writer.write_jsonl(
            s3,
            cfg.lake_bucket,
            ops_writer.anomaly_key(
                f"{run_id}-verify",
                now,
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
                    anomaly_type="SETTLEMENT_NOT_APPLIED",
                    reasons=[
                        f"expected settled_sequence>={expected_seq} "
                        f"version>={expected_ver}, "
                        f"observed {obs_seq}/{obs_ver}"
                    ],
                    escalate=True,
                )
            ],
        )

    return {"resolved": resolved}
