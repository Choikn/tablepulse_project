"""Periodic authoritative inventory settlement calculation.

This intentionally mirrors TRE-29's safe-contiguous-cutoff semantics.  A
periodic run is a settlement producer, not a DynamoDB inventory writer: the
result is sent through the existing settlement Kinesis stream and Flink folds
the post-cutoff live tail into the serving projection.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation


@dataclass(frozen=True, slots=True)
class PeriodicSettlement:
    store_id: str
    ingredient_id: str
    settled_sequence: int
    settled_quantity: Decimal
    settlement_version: int


def compute_settlement(
    rows: list[dict[str, str | None]],
    *,
    current_settled_sequence: int,
    current_settlement_version: int,
    store_id: str,
    ingredient_id: str,
) -> PeriodicSettlement | None:
    """Return the safe contiguous cutoff after the current base.

    ``remaining_quantity`` is the authoritative absolute quantity at an
    inventory sequence.  Conflicting rows at one sequence stop the run before
    that sequence, exactly like the targeted reconciliation correction.
    """

    parsed: dict[int, set[Decimal]] = {}
    for row in rows:
        raw_seq = row.get("inventory_sequence")
        raw_qty = row.get("remaining_quantity")
        if raw_seq in (None, "") or raw_qty in (None, ""):
            continue
        try:
            sequence = int(str(raw_seq))
            quantity = Decimal(str(raw_qty))
        except (ValueError, InvalidOperation):
            continue
        if sequence <= current_settled_sequence or not quantity.is_finite():
            continue
        parsed.setdefault(sequence, set()).add(quantity)

    if not parsed:
        return None
    expected = current_settled_sequence + 1
    if current_settled_sequence == 0:
        expected = min(parsed)
    cutoff: int | None = None
    while expected in parsed:
        values = parsed[expected]
        if len(values) != 1:
            break
        cutoff = expected
        expected += 1
    if cutoff is None:
        return None
    quantity = next(iter(parsed[cutoff]))
    return PeriodicSettlement(
        store_id=store_id,
        ingredient_id=ingredient_id,
        settled_sequence=cutoff,
        settled_quantity=quantity,
        # Version ordering is scoped to a cutoff; Flink compares sequence
        # first and revision second.
        settlement_version=current_settlement_version + 1,
    )
