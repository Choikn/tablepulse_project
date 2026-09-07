"""Targeted Bronze 재계산 → safe contiguous cutoff + settled_quantity.

``inventory_consumed`` / ``inventory_received`` 둘 다 이벤트 직후 backend 재고
스냅샷 ``data.remaining_quantity`` 를 담으므로, 0부터 delta를 replay하지 않고
contiguous cutoff sequence를 가진 이벤트의 ``remaining_quantity`` 를 그대로
``settled_quantity`` 로 쓴다.

``settled_sequence`` 는 ``max_seen`` 이 아니라 **검증된 last_contiguous** 까지만
전진한다: 12501이 없고 12502가 있으면 cutoff는 12500에 머문다.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation


@dataclass(frozen=True)
class TargetedRow:
    inventory_sequence: int
    event_id: str
    event_type: str
    remaining_quantity: Decimal


@dataclass
class CorrectionResult:
    settled: bool
    current_settled_sequence: int
    new_settled_sequence: int
    new_settled_quantity: str  # decimal 문자열 (settlement 메시지 계약)
    new_settlement_version: int
    source_event_ids: list[str] = field(default_factory=list)
    conflict: bool = False
    reason: str | None = None


def parse_targeted_rows(rows: list[dict[str, str]]) -> list[TargetedRow]:
    out: list[TargetedRow] = []
    for row in rows:
        seq_raw = row.get("inventory_sequence")
        rq_raw = row.get("remaining_quantity")
        if seq_raw in (None, "") or rq_raw in (None, ""):
            continue
        try:
            rq = Decimal(rq_raw)
        except InvalidOperation:
            continue
        out.append(
            TargetedRow(
                inventory_sequence=int(seq_raw),
                event_id=row.get("event_id") or "",
                event_type=row.get("event_type") or "",
                remaining_quantity=rq,
            )
        )
    out.sort(key=lambda r: r.inventory_sequence)
    return out


def compute(
    rows: list[TargetedRow],
    *,
    current_settled_sequence: int,
    current_settlement_version: int,
) -> CorrectionResult:
    by_seq: dict[int, list[TargetedRow]] = {}
    for row in rows:
        if row.inventory_sequence <= current_settled_sequence:
            continue
        by_seq.setdefault(row.inventory_sequence, []).append(row)

    def no_progress(reason: str, *, conflict: bool = False) -> CorrectionResult:
        return CorrectionResult(
            settled=False,
            current_settled_sequence=current_settled_sequence,
            new_settled_sequence=current_settled_sequence,
            new_settled_quantity="0",
            new_settlement_version=current_settlement_version,
            conflict=conflict,
            reason=reason,
        )

    expected = current_settled_sequence + 1
    # 콜드스타트: 아직 정산 이력이 없으면(settled_sequence=0) targeted 쿼리가
    # 시퀀스 1을 포함하지 않을 수 있다(첫 이벤트가 lookback 밖 / 훨씬 이전).
    # remaining_quantity가 절대 스냅샷이므로 결과의 최소 시퀀스부터 contiguous run을
    # 시작하면 된다 — 그 이전 히스토리는 Bronze/Silver의 몫이고, 실시간 projection의
    # 절대 기준점은 이 cutoff에서 새로 잡힌다.
    if current_settled_sequence == 0 and by_seq:
        expected = min(by_seq)
    cutoff_row: TargetedRow | None = None
    source_ids: list[str] = []
    conflict = False

    while expected in by_seq:
        candidates = by_seq[expected]
        distinct = {r.remaining_quantity for r in candidates}
        if len(distinct) > 1:
            # 같은 sequence의 중복 이벤트가 remaining_quantity 불일치 →
            # 그 sequence 직전까지만 안전.
            conflict = True
            break
        cutoff_row = candidates[0]
        source_ids.extend(r.event_id for r in candidates if r.event_id)
        expected += 1

    if cutoff_row is None:
        return no_progress(
            "remaining_quantity_conflict" if conflict else "no_contiguous_progress",
            conflict=conflict,
        )

    return CorrectionResult(
        settled=True,
        current_settled_sequence=current_settled_sequence,
        new_settled_sequence=cutoff_row.inventory_sequence,
        new_settled_quantity=format(cutoff_row.remaining_quantity, "f"),
        new_settlement_version=current_settlement_version + 1,
        source_event_ids=source_ids,
        conflict=conflict,
        reason="conflict_after_cutoff" if conflict else None,
    )
