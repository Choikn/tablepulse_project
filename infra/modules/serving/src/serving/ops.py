"""운영자(Admin) Traceability 뷰 조립 — 순수 함수.

입력은 S3 ``ops/`` 의 JSONL 문서들 (``recon`` 모듈 ``ops_writer`` 가 쓴 것):

    ops/reconciliation_result/date=*/<run_id>.jsonl         phase="detect" | "verify"
    ops/data_quality_anomaly/date=*/<run_id>.jsonl
    ops/settlement_history/date=*/<run_id>.jsonl

세 계열을 ``run_id`` 로 엮어 Settlement Timeline + Anomaly 복구 흐름을 만든다.
Step Functions API를 안 뒤져도 됨 — 필요한 값이 전부 ops 문서에 있다.
"""

from __future__ import annotations

import json

# 수동/부트스트랩 실행 흔적은 운영 뷰에서 숨긴다 (실제 파이프라인 상태만 보여줌).
_TEST_RUN_PREFIXES = ("manual", "boot", "bootstrap", "smoke", "test")


def _timestamp(document: dict, field: str) -> str:
    return str(document.get(field) or "")


def _duration_seconds(document: dict) -> float | None:
    from datetime import datetime

    try:
        started = datetime.fromisoformat(
            _timestamp(document, "started_at").replace("Z", "+00:00")
        )
        finished = datetime.fromisoformat(
            _timestamp(document, "finished_at").replace("Z", "+00:00")
        )
    except ValueError:
        return None
    return max(0.0, (finished - started).total_seconds())


def _counts(value: object) -> object:
    if not isinstance(value, str):
        return value
    try:
        parsed = json.loads(value)
    except ValueError:
        return value
    return parsed


def summarize_batch_runs(documents: list[dict], *, limit: int = 10) -> dict:
    """Summarize existing Silver/Gold processing-run audit rows for Ops UI."""
    rows = [d for d in documents if d.get("phase") in {"silver", "gold"}]
    if not rows:
        return {
            "status": "unknown",
            "last_execution": None,
            "last_successful_execution": None,
            "last_failed_execution": None,
            "recent_executions": [],
        }

    groups: dict[str, list[dict]] = {}
    for row in rows:
        execution_id = str(
            row.get("execution_id") or row.get("processing_run_id") or ""
        )
        groups.setdefault(execution_id, []).append(row)

    executions: list[dict] = []
    for execution_id, phases in groups.items():
        phases = sorted(phases, key=lambda item: _timestamp(item, "finished_at"))
        latest = phases[-1]
        statuses = {str(item.get("status", "")).upper() for item in phases}
        status = "FAILED" if "FAILED" in statuses else (
            "SUCCEEDED" if statuses and statuses <= {"SUCCEEDED"} else "RUNNING"
        )
        errors = [str(item.get("error")) for item in phases if item.get("error")]
        executions.append(
            {
                "execution_id": execution_id,
                "status": status,
                "target_date": latest.get("target_date"),
                "started_at": min(_timestamp(item, "started_at") for item in phases),
                "finished_at": max(_timestamp(item, "finished_at") for item in phases),
                "processing_run_ids": [
                    str(item.get("processing_run_id"))
                    for item in phases
                    if item.get("processing_run_id")
                ],
                "phases": [
                    {
                        "phase": item.get("phase"),
                        "status": item.get("status"),
                        "processing_run_id": item.get("processing_run_id"),
                        "started_at": item.get("started_at"),
                        "finished_at": item.get("finished_at"),
                        "duration_seconds": _duration_seconds(item),
                        "target_date": item.get("target_date"),
                        "counts": _counts(item.get("counts")),
                        "error": item.get("error"),
                    }
                    for item in phases
                ],
                "error": errors[-1] if errors else None,
            }
        )

    executions.sort(
        key=lambda item: item["finished_at"] or item["started_at"], reverse=True
    )
    latest = executions[0]
    successful = next(
        (item for item in executions if item["status"] == "SUCCEEDED"), None
    )
    failed = next((item for item in executions if item["status"] == "FAILED"), None)
    return {
        "status": "critical" if latest["status"] == "FAILED" else "healthy",
        "last_execution": latest,
        "last_successful_execution": successful,
        "last_failed_execution": failed,
        "recent_executions": executions[:limit],
    }


def _is_test_run(run_id: object) -> bool:
    s = str(run_id or "")
    return any(s.startswith(p) for p in _TEST_RUN_PREFIXES)


def parse_jsonl(text: str) -> list[dict]:
    out: list[dict] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
        except ValueError:
            continue
        if isinstance(doc, dict):
            out.append(doc)
    return out


def _verify_index(recon_docs: list[dict]) -> dict[tuple[str, str, str], dict]:
    """(run_id, store_id, ingredient_id) → verify 문서."""
    idx: dict[tuple[str, str, str], dict] = {}
    for d in recon_docs:
        if d.get("phase") != "verify":
            continue
        key = (
            str(d.get("run_id", "")),
            str(d.get("store_id", "")),
            str(d.get("ingredient_id", "")),
        )
        idx[key] = d
    return idx


def _detect_index(recon_docs: list[dict]) -> dict[tuple[str, str, str], dict]:
    """(run_id, store_id, ingredient_id) → detect key evidence."""
    idx: dict[tuple[str, str, str], dict] = {}
    for doc in recon_docs:
        if doc.get("phase") != "detect":
            continue
        run_id = str(doc.get("run_id", ""))
        for key in doc.get("keys", []):
            identity = (
                run_id,
                str(key.get("store_id", "")),
                str(key.get("ingredient_id", "")),
            )
            idx[identity] = key
    return idx


def _superseding_settlement(
    anomaly: dict,
    detect_key: dict | None,
    settlements_by_identity: dict[tuple[str, str], list[dict]],
) -> dict | None:
    """Return a later settlement that already covers an unresolved anomaly.

    A reconciliation window can be detected before an earlier correction finishes,
    or be processed after another run has already advanced the same checkpoint.
    In that case ComputeCorrection correctly emits no second settlement, but the
    old anomaly must not remain displayed as an active GAP.
    """
    if anomaly.get("anomaly_type") != "UNRESOLVED_GAP" or detect_key is None:
        return None
    max_sequence = detect_key.get("bronze_max_sequence")
    if max_sequence in (None, ""):
        return None
    try:
        required_sequence = int(max_sequence)
    except (TypeError, ValueError):
        return None
    identity = (str(anomaly.get("store_id", "")), str(anomaly.get("ingredient_id", "")))
    candidates = settlements_by_identity.get(identity, [])
    covered = [
        settlement
        for settlement in candidates
        if _as_int(settlement.get("settled_sequence")) >= required_sequence
    ]
    if not covered:
        return None
    return max(
        covered,
        key=lambda settlement: (
            _as_int(settlement.get("settled_sequence")),
            _as_int(settlement.get("settlement_version")),
            str(settlement.get("emitted_at") or settlement.get("settled_at") or ""),
        ),
    )


def _as_int(value: object, default: int = -1) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _settlement_status(settlement: dict, verify: dict | None) -> str:
    if verify is None:
        return "PENDING"
    return "APPLIED" if verify.get("resolved") else "FAILED"


def build_settlement_timeline(
    settlement_docs: list[dict],
    recon_docs: list[dict],
    anomaly_docs: list[dict],
    *,
    limit: int = 40,
    include_test_runs: bool = False,
) -> list[dict]:
    if not include_test_runs:
        settlement_docs = [
            s for s in settlement_docs if not _is_test_run(s.get("run_id"))
        ]
        anomaly_docs = [
            a for a in anomaly_docs if not _is_test_run(a.get("run_id"))
        ]

    verify_idx = _verify_index(recon_docs)
    detect_idx = _detect_index(recon_docs)
    settlements_by_identity: dict[tuple[str, str], list[dict]] = {}
    for settlement in settlement_docs:
        identity = (
            str(settlement.get("store_id", "")),
            str(settlement.get("ingredient_id", "")),
        )
        settlements_by_identity.setdefault(identity, []).append(settlement)
    rows: list[dict] = []

    seen: set[tuple[str, str, str]] = set()
    for s in settlement_docs:
        run_id = str(s.get("run_id", ""))
        store_id = str(s.get("store_id", ""))
        ingredient_id = str(s.get("ingredient_id", ""))
        seen.add((run_id, store_id, ingredient_id))
        verify = verify_idx.get((run_id, store_id, ingredient_id))
        rows.append(
            {
                "run_id": run_id,
                "at": s.get("emitted_at") or s.get("settled_at"),
                "store_id": store_id,
                "ingredient_id": ingredient_id,
                "status": _settlement_status(s, verify),
                "prev_settled_sequence": s.get("prev_settled_sequence"),
                "settled_sequence": s.get("settled_sequence"),
                "settled_quantity": s.get("settled_quantity"),
                "settlement_version": s.get("settlement_version"),
                "conflict": s.get("conflict", False),
                "verify": None
                if verify is None
                else {
                    "resolved": verify.get("resolved"),
                    "expected_settled_sequence": verify.get(
                        "expected_settled_sequence"
                    ),
                    "observed_settled_sequence": verify.get(
                        "observed_settled_sequence"
                    ),
                },
            }
        )

    # settlement이 발행조차 안 된 케이스: UNRESOLVED_GAP anomaly
    for a in anomaly_docs:
        if a.get("anomaly_type") not in ("UNRESOLVED_GAP", "SETTLEMENT_NOT_APPLIED"):
            continue
        key = (
            str(a.get("run_id", "")),
            str(a.get("store_id", "")),
            str(a.get("ingredient_id", "")),
        )
        if key in seen:
            continue
        detect_key = detect_idx.get(key)
        superseding = _superseding_settlement(
            a, detect_key, settlements_by_identity
        )
        rows.append(
            {
                "run_id": key[0],
                "at": a.get("detected_at"),
                "store_id": key[1],
                "ingredient_id": key[2],
                "status": (
                    "RESOLVED"
                    if superseding is not None
                    else (
                        "GAP"
                        if a.get("anomaly_type") == "UNRESOLVED_GAP"
                        else "FAILED"
                    )
                ),
                "prev_settled_sequence": None,
                "settled_sequence": (
                    superseding.get("settled_sequence") if superseding else None
                ),
                "settled_quantity": (
                    superseding.get("settled_quantity") if superseding else None
                ),
                "settlement_version": (
                    superseding.get("settlement_version") if superseding else None
                ),
                "conflict": False,
                "reasons": a.get("reasons", []),
                "resolution": (
                    "later_settlement" if superseding is not None else None
                ),
                "resolved_by_run_id": (
                    superseding.get("run_id") if superseding else None
                ),
            }
        )

    rows.sort(key=lambda r: str(r.get("at") or ""), reverse=True)
    return rows[:limit]


def build_anomaly_recoveries(
    anomaly_docs: list[dict],
    settlement_docs: list[dict],
    recon_docs: list[dict],
    *,
    limit: int = 20,
    include_test_runs: bool = False,
) -> list[dict]:
    if not include_test_runs:
        anomaly_docs = [
            a for a in anomaly_docs if not _is_test_run(a.get("run_id"))
        ]
        settlement_docs = [
            s for s in settlement_docs if not _is_test_run(s.get("run_id"))
        ]
    verify_idx = _verify_index(recon_docs)
    detect_idx = _detect_index(recon_docs)
    settle_idx: dict[tuple[str, str, str], dict] = {
        (
            str(s.get("run_id", "")),
            str(s.get("store_id", "")),
            str(s.get("ingredient_id", "")),
        ): s
        for s in settlement_docs
    }
    settlements_by_identity: dict[tuple[str, str], list[dict]] = {}
    for settlement in settlement_docs:
        identity = (
            str(settlement.get("store_id", "")),
            str(settlement.get("ingredient_id", "")),
        )
        settlements_by_identity.setdefault(identity, []).append(settlement)

    out: list[dict] = []
    for a in anomaly_docs:
        run_id = str(a.get("run_id", ""))
        store_id = str(a.get("store_id", ""))
        ingredient_id = str(a.get("ingredient_id", ""))
        key = (run_id, store_id, ingredient_id)
        settlement = settle_idx.get(key)
        verify = verify_idx.get(key)
        detect_key = detect_idx.get(key)
        superseding = _superseding_settlement(
            a, detect_key, settlements_by_identity
        )
        # An UNRESOLVED_GAP can be closed by a later reconciliation run. In
        # that case there is no verify document under the original run_id, but
        # the later settlement is still the authoritative step-2/step-3
        # evidence. Surface it instead of showing a misleading pair of null
        # steps beside a resolved outcome.
        effective_settlement = settlement or superseding
        observed = a.get("observed")
        expected = a.get("expected")
        if detect_key is not None:
            observed = observed or {
                name: detect_key.get(name)
                for name in (
                    "bronze_raw_record_count",
                    "flink_raw_source_count",
                    "flink_accounted_count",
                    "flink_unresolved_gap_count",
                )
                if detect_key.get(name) is not None
            }
            expected = expected or {
                "transport": "bronze_raw == flink_raw",
                "gaps": 0,
            }
        resolved = superseding is not None or bool(
            verify is not None and verify.get("resolved")
        )

        out.append(
            {
                "run_id": run_id,
                "detected_at": a.get("detected_at"),
                "store_id": store_id,
                "ingredient_id": ingredient_id,
                "window_start": a.get("window_start"),
                "anomaly_type": a.get("anomaly_type"),
                # Escalation is actionable state, not immutable history. Once
                # a verify or later settlement closes the anomaly, do not
                # leave the UI suggesting that operator escalation is still
                # required.
                "escalate": bool(a.get("escalate", False)) and not resolved,
                # Step 1 — detect: Bronze vs Flink 카운트 불일치
                "step1_detect": {
                    "reasons": a.get("reasons", []),
                    "observed": observed,
                    "expected": expected,
                    "safe_cutoff_hint": a.get("safe_cutoff_hint"),
                },
                # Step 2 — ComputeCorrection: Athena over S3 Bronze → cutoff
                "step2_compute_correction": None
                if effective_settlement is None
                else {
                    "source": (
                        "later_settlement"
                        if superseding is not None and settlement is None
                        else "athena:bronze_events"
                    ),
                    "prev_settled_sequence": effective_settlement.get(
                        "prev_settled_sequence"
                    ),
                    "safe_contiguous_cutoff": effective_settlement.get(
                        "settled_sequence"
                    ),
                    "settled_quantity": effective_settlement.get(
                        "settled_quantity"
                    ),
                    "settlement_version": effective_settlement.get(
                        "settlement_version"
                    ),
                    "source_event_ids": effective_settlement.get(
                        "source_event_ids", []
                    ),
                    "conflict": effective_settlement.get("conflict", False),
                    "resolved_by_run_id": (
                        superseding.get("run_id") if superseding else None
                    ),
                },
                # Step 3 — Settlement Kinesis → Flink apply_settlement → DynamoDB
                "step3_apply": None
                if verify is None and superseding is None
                else {
                    "target": "dynamodb:inventory_realtime_state",
                    "expected_settled_sequence": (
                        verify.get("expected_settled_sequence")
                        if verify is not None
                        else superseding.get("settled_sequence")
                    ),
                    "expected_settlement_version": (
                        verify.get("expected_settlement_version")
                        if verify is not None
                        else superseding.get("settlement_version")
                    ),
                    "observed_settled_sequence": (
                        verify.get("observed_settled_sequence")
                        if verify is not None
                        else superseding.get("settled_sequence")
                    ),
                    "observed_settlement_version": (
                        verify.get("observed_settlement_version")
                        if verify is not None
                        else superseding.get("settlement_version")
                    ),
                    "resolved": (
                        verify.get("resolved")
                        if verify is not None
                        else True
                    ),
                    "resolution": (
                        "later_settlement" if verify is None else None
                    ),
                    "resolved_by_run_id": (
                        superseding.get("run_id") if superseding else None
                    ),
                },
                "outcome": _recovery_outcome(a, settlement, verify, superseding),
                "superseding_settlement": (
                    None
                    if superseding is None
                    else {
                        "run_id": superseding.get("run_id"),
                        "settled_sequence": superseding.get("settled_sequence"),
                        "settled_quantity": superseding.get("settled_quantity"),
                        "settlement_version": superseding.get(
                            "settlement_version"
                        ),
                        "emitted_at": superseding.get("emitted_at"),
                    }
                ),
            }
        )

    out.sort(key=lambda r: str(r.get("detected_at") or ""), reverse=True)
    return out[:limit]


def _recovery_outcome(
    anomaly: dict,
    settlement: dict | None,
    verify: dict | None,
    superseding: dict | None = None,
) -> str:
    if superseding is not None:
        return "resolved_by_later_settlement"
    if anomaly.get("anomaly_type") == "UNRESOLVED_GAP":
        return "unresolved_gap"  # cutoff 전진 불가 → settlement 발행 안 함
    if settlement is None:
        return "pending_correction"
    if verify is None:
        return "awaiting_flink"
    return "resolved" if verify.get("resolved") else "settlement_not_applied"


def summarize_reconciliation(recon_docs: list[dict]) -> dict:
    """가장 최근 detect 결과 + 최근 window들의 status 집계."""
    detects = [
        d
        for d in recon_docs
        if d.get("phase") == "detect" and not _is_test_run(d.get("run_id"))
    ]
    detects.sort(key=lambda d: str(d.get("checked_at") or ""), reverse=True)
    if not detects:
        return {"latest_status": "unknown", "latest_window": None, "recent": {}}

    latest = detects[0]
    counts: dict[str, int] = {}
    for d in detects[:24]:  # 최근 ~2시간(5분 tick)
        counts[d.get("status", "?")] = counts.get(d.get("status", "?"), 0) + 1

    return {
        "latest_status": latest.get("status"),
        "latest_window": latest.get("window_start"),
        "latest_checked_at": latest.get("checked_at"),
        "latest_failed_keys": [
            f"{k.get('store_id')}/{k.get('ingredient_id')}"
            for k in latest.get("keys", [])
            if not (
                k.get("transport_ok")
                and k.get("accounting_ok")
                and k.get("sequence_ok")
            )
        ],
        "recent": counts,
    }
