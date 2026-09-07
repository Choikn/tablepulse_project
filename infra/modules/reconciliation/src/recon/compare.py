"""Transport / Accounting / Sequence 검증 판정 (순수 함수).

- **Transport completeness**: ``bronze.raw_record_count == flink.raw_source_count``
- **Flink accounting**: ``flink.raw_source_count == flink.accounted_count``
- **Sequence continuity**: ``flink.unresolved_gap_count == 0``

한 window의 판정은 PASS / FAIL / INCONCLUSIVE.
INCONCLUSIVE = Flink RECON 행이 아직 확정되지 않음(다음 tick 재시도).
"""

from __future__ import annotations

from dataclasses import dataclass, field

from recon.bronze_counts import BronzeCount
from recon.flink_meta import FlinkWindowRow

Key = tuple[str, str]

PASS = "PASS"
FAIL = "FAIL"
INCONCLUSIVE = "INCONCLUSIVE"


@dataclass
class KeyResult:
    store_id: str
    ingredient_id: str
    bronze: BronzeCount | None
    flink: FlinkWindowRow | None
    transport_ok: bool = True
    accounting_ok: bool = True
    sequence_ok: bool = True
    reasons: list[str] = field(default_factory=list)
    safe_cutoff_hint: int | None = None

    @property
    def failed(self) -> bool:
        return not (self.transport_ok and self.accounting_ok and self.sequence_ok)


@dataclass
class ReconOutcome:
    status: str
    keys: list[KeyResult]


def evaluate(
    bronze: dict[Key, BronzeCount], flink: dict[Key, FlinkWindowRow]
) -> ReconOutcome:
    # 아무 것도 없으면 PASS (그 window에 트래픽이 없었음).
    if not bronze and not flink:
        return ReconOutcome(PASS, [])
    # Bronze엔 레코드가 있는데 Flink 메타데이터가 아직 없음 → 확정 전. 재시도.
    if bronze and not flink:
        return ReconOutcome(INCONCLUSIVE, [])

    results: list[KeyResult] = []
    for key in sorted(set(bronze) | set(flink)):
        results.append(_evaluate_key(key, bronze.get(key), flink.get(key)))

    status = FAIL if any(r.failed for r in results) else PASS
    return ReconOutcome(status, results)


def _evaluate_key(
    key: Key, b: BronzeCount | None, f: FlinkWindowRow | None
) -> KeyResult:
    store_id, ingredient_id = key
    kr = KeyResult(store_id, ingredient_id, b, f)

    if f is None:
        kr.transport_ok = False
        kr.reasons.append("flink_missing_key")
        return kr
    if b is None:
        kr.transport_ok = False
        kr.reasons.append("bronze_missing_key")
        # Flink는 봤는데 Bronze엔 없음 — sequence 정보는 그래도 검사
        _check_accounting(kr, f)
        _check_sequence(kr, f)
        return kr

    if b.raw_record_count != f.raw_source_count:
        kr.transport_ok = False
        kr.reasons.append(
            f"transport_mismatch bronze={b.raw_record_count} "
            f"flink_raw={f.raw_source_count}"
        )
    _check_accounting(kr, f)
    _check_sequence(kr, f)
    return kr


def _check_accounting(kr: KeyResult, f: FlinkWindowRow) -> None:
    if f.raw_source_count != f.accounted_count:
        kr.accounting_ok = False
        kr.reasons.append(
            f"accounting_mismatch raw={f.raw_source_count} "
            f"accounted={f.accounted_count}"
        )


def _check_sequence(kr: KeyResult, f: FlinkWindowRow) -> None:
    if f.unresolved_gap_count > 0:
        kr.sequence_ok = False
        kr.safe_cutoff_hint = f.last_contiguous_sequence
        kr.reasons.append(
            f"unresolved_gap count={f.unresolved_gap_count} "
            f"last_contiguous={f.last_contiguous_sequence} "
            f"max_seen={f.max_seen_sequence}"
        )
    elif f.max_seen_sequence != f.last_contiguous_sequence:
        # gap은 없지만 frontier가 아직 max에 안 붙음 — 경고만
        kr.reasons.append(
            f"frontier_behind last_contiguous={f.last_contiguous_sequence} "
            f"max_seen={f.max_seen_sequence}"
        )
