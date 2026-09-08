"""Ops 감사 이력 레코드 빌더 + S3 JSONL writer.

경로 (``docs/data-platform-storage-layout.md`` §11):
    ops/reconciliation_result/date=YYYY-MM-DD/<run_id>.jsonl
    ops/data_quality_anomaly/date=YYYY-MM-DD/<run_id>.jsonl
    ops/settlement_history/date=YYYY-MM-DD/<run_id>.jsonl
"""

from __future__ import annotations

import json
from datetime import datetime

from recon.compare import KeyResult, ReconOutcome
from recon.correction import CorrectionResult


def _date(dt: datetime) -> str:
    return dt.astimezone().strftime("%Y-%m-%d") if dt.tzinfo is None else dt.strftime(
        "%Y-%m-%d"
    )


def _scoped_name(
    run_id: str,
    *,
    store_id: str | None = None,
    ingredient_id: str | None = None,
) -> str:
    if store_id is None and ingredient_id is None:
        return run_id
    if not store_id or not ingredient_id:
        raise ValueError("store_id and ingredient_id must be provided together")
    return f"{run_id}-{store_id}-{ingredient_id}"


def recon_result_key(
    run_id: str,
    dt: datetime,
    *,
    store_id: str | None = None,
    ingredient_id: str | None = None,
) -> str:
    name = _scoped_name(
        run_id, store_id=store_id, ingredient_id=ingredient_id
    )
    return f"ops/reconciliation_result/date={_date(dt)}/{name}.jsonl"


def anomaly_key(
    run_id: str,
    dt: datetime,
    *,
    store_id: str | None = None,
    ingredient_id: str | None = None,
) -> str:
    name = _scoped_name(
        run_id, store_id=store_id, ingredient_id=ingredient_id
    )
    return f"ops/data_quality_anomaly/date={_date(dt)}/{name}.jsonl"


def settlement_history_key(
    run_id: str,
    dt: datetime,
    *,
    store_id: str | None = None,
    ingredient_id: str | None = None,
) -> str:
    name = _scoped_name(
        run_id, store_id=store_id, ingredient_id=ingredient_id
    )
    return f"ops/settlement_history/date={_date(dt)}/{name}.jsonl"


def _key_doc(kr: KeyResult) -> dict:
    b = kr.bronze
    f = kr.flink
    return {
        "store_id": kr.store_id,
        "ingredient_id": kr.ingredient_id,
        "bronze_raw_record_count": b.raw_record_count if b else None,
        "bronze_unique_event_count": b.unique_event_count if b else None,
        "bronze_max_sequence": b.max_sequence if b else None,
        "flink_raw_source_count": f.raw_source_count if f else None,
        "flink_accounted_count": f.accounted_count if f else None,
        "flink_accepted_count": f.accepted_count if f else None,
        "flink_duplicate_count": f.duplicate_count if f else None,
        "flink_parse_reject_count": f.parse_reject_count if f else None,
        "flink_contract_reject_count": f.contract_reject_count if f else None,
        "flink_max_seen_sequence": f.max_seen_sequence if f else None,
        "flink_last_contiguous_sequence": f.last_contiguous_sequence if f else None,
        "flink_unresolved_gap_count": f.unresolved_gap_count if f else None,
        "transport_ok": kr.transport_ok,
        "accounting_ok": kr.accounting_ok,
        "sequence_ok": kr.sequence_ok,
        "safe_cutoff_hint": kr.safe_cutoff_hint,
        "reasons": list(kr.reasons),
    }


def reconciliation_result_doc(
    *,
    run_id: str,
    phase: str,
    window_start: datetime,
    window_end: datetime,
    checked_at: datetime,
    outcome: ReconOutcome,
) -> dict:
    return {
        "run_id": run_id,
        "phase": phase,
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "checked_at": checked_at.isoformat(),
        "status": outcome.status,
        "keys": [_key_doc(kr) for kr in outcome.keys],
    }


def verify_result_doc(
    *,
    run_id: str,
    store_id: str,
    ingredient_id: str,
    checked_at: datetime,
    resolved: bool,
    expected_sequence: int,
    expected_version: int,
    observed_sequence: int,
    observed_version: int,
) -> dict:
    return {
        "run_id": run_id,
        "phase": "verify",
        "checked_at": checked_at.isoformat(),
        "status": "PASS" if resolved else "FAIL",
        "store_id": store_id,
        "ingredient_id": ingredient_id,
        "expected_settled_sequence": expected_sequence,
        "expected_settlement_version": expected_version,
        "observed_settled_sequence": observed_sequence,
        "observed_settlement_version": observed_version,
        "resolved": resolved,
    }


def anomaly_doc(
    *,
    run_id: str,
    detected_at: datetime,
    store_id: str,
    ingredient_id: str,
    window_start: datetime,
    anomaly_type: str,
    reasons: list[str],
    observed: object = None,
    expected: object = None,
    safe_cutoff_hint: int | None = None,
    escalate: bool = False,
) -> dict:
    return {
        "run_id": run_id,
        "detected_at": detected_at.isoformat(),
        "store_id": store_id,
        "ingredient_id": ingredient_id,
        "window_start": window_start.isoformat(),
        "anomaly_type": anomaly_type,
        "reasons": reasons,
        "observed": observed,
        "expected": expected,
        "safe_cutoff_hint": safe_cutoff_hint,
        "escalate": escalate,
    }


def settlement_history_doc(
    *,
    run_id: str,
    emitted_at: str,
    store_id: str,
    ingredient_id: str,
    prev_settled_sequence: int,
    prev_settlement_version: int,
    result: CorrectionResult,
) -> dict:
    return {
        "run_id": run_id,
        "emitted_at": emitted_at,
        "store_id": store_id,
        "ingredient_id": ingredient_id,
        "prev_settled_sequence": prev_settled_sequence,
        "prev_settlement_version": prev_settlement_version,
        "settled_sequence": result.new_settled_sequence,
        "settled_quantity": result.new_settled_quantity,
        "settlement_version": result.new_settlement_version,
        "settled_at": emitted_at,
        "source_event_ids": result.source_event_ids,
        "conflict": result.conflict,
        "reconciliation_run_id": run_id,
    }


def write_jsonl(s3_client, bucket: str, key: str, records: list[dict]) -> None:
    body = "\n".join(json.dumps(r, ensure_ascii=False) for r in records)
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson",
    )
