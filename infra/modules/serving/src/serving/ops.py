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
    verify_idx = _verify_index(recon_docs)
    rows: list[dict] = []

    if not include_test_runs:
        settlement_docs = [
            s for s in settlement_docs if not _is_test_run(s.get("run_id"))
        ]
        anomaly_docs = [
            a for a in anomaly_docs if not _is_test_run(a.get("run_id"))
        ]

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
        rows.append(
            {
                "run_id": key[0],
                "at": a.get("detected_at"),
                "store_id": key[1],
                "ingredient_id": key[2],
                "status": "GAP"
                if a.get("anomaly_type") == "UNRESOLVED_GAP"
                else "FAILED",
                "prev_settled_sequence": None,
                "settled_sequence": None,
                "settled_quantity": None,
                "settlement_version": None,
                "conflict": False,
                "reasons": a.get("reasons", []),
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
    verify_idx = _verify_index(recon_docs)
    settle_idx: dict[tuple[str, str, str], dict] = {
        (
            str(s.get("run_id", "")),
            str(s.get("store_id", "")),
            str(s.get("ingredient_id", "")),
        ): s
        for s in settlement_docs
    }

    out: list[dict] = []
    for a in anomaly_docs:
        run_id = str(a.get("run_id", ""))
        store_id = str(a.get("store_id", ""))
        ingredient_id = str(a.get("ingredient_id", ""))
        key = (run_id, store_id, ingredient_id)
        settlement = settle_idx.get(key)
        verify = verify_idx.get(key)

        out.append(
            {
                "run_id": run_id,
                "detected_at": a.get("detected_at"),
                "store_id": store_id,
                "ingredient_id": ingredient_id,
                "window_start": a.get("window_start"),
                "anomaly_type": a.get("anomaly_type"),
                "escalate": a.get("escalate", False),
                # Step 1 — detect: Bronze vs Flink 카운트 불일치
                "step1_detect": {
                    "reasons": a.get("reasons", []),
                    "observed": a.get("observed"),
                    "expected": a.get("expected"),
                    "safe_cutoff_hint": a.get("safe_cutoff_hint"),
                },
                # Step 2 — ComputeCorrection: Athena over S3 Bronze → cutoff
                "step2_compute_correction": None
                if settlement is None
                else {
                    "source": "athena:bronze_events",
                    "prev_settled_sequence": settlement.get(
                        "prev_settled_sequence"
                    ),
                    "safe_contiguous_cutoff": settlement.get("settled_sequence"),
                    "settled_quantity": settlement.get("settled_quantity"),
                    "settlement_version": settlement.get("settlement_version"),
                    "source_event_ids": settlement.get("source_event_ids", []),
                    "conflict": settlement.get("conflict", False),
                },
                # Step 3 — Settlement Kinesis → Flink apply_settlement → DynamoDB
                "step3_apply": None
                if verify is None
                else {
                    "target": "dynamodb:inventory_realtime_state",
                    "expected_settled_sequence": verify.get(
                        "expected_settled_sequence"
                    ),
                    "expected_settlement_version": verify.get(
                        "expected_settlement_version"
                    ),
                    "observed_settled_sequence": verify.get(
                        "observed_settled_sequence"
                    ),
                    "observed_settlement_version": verify.get(
                        "observed_settlement_version"
                    ),
                    "resolved": verify.get("resolved"),
                },
                "outcome": _recovery_outcome(a, settlement, verify),
            }
        )

    out.sort(key=lambda r: str(r.get("detected_at") or ""), reverse=True)
    return out[:limit]


def _recovery_outcome(
    anomaly: dict, settlement: dict | None, verify: dict | None
) -> str:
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
