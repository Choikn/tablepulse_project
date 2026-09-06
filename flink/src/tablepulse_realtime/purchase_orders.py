"""Purchase-order realtime serving projection."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from tablepulse_realtime.projections import PurchaseOrderStateRecord
from tablepulse_realtime.sequence import SequenceTracker


@dataclass(slots=True)
class PurchaseOrderProjector:
    """Apply purchase-order sequence updates once per purchase order."""

    _tracker: SequenceTracker | None = None
    _record: PurchaseOrderStateRecord | None = None

    def apply_event(
        self,
        *,
        store_id: str,
        purchase_order_id: str,
        supplier_id: str,
        ingredient_id: str,
        ordered_quantity: Decimal,
        unit: str,
        expected_at: datetime,
        sequence: int,
        as_of: datetime,
    ) -> PurchaseOrderStateRecord | None:
        if self._tracker is None:
            self._tracker = SequenceTracker()
        result = self._tracker.observe(
            sequence, int(expected_at.timestamp() * 1000), payload=sequence
        )
        if result.duplicate or not result.newly_contiguous:
            return None
        self._record = PurchaseOrderStateRecord(
            store_id=store_id,
            purchase_order_id=purchase_order_id,
            supplier_id=supplier_id,
            ingredient_id=ingredient_id,
            ordered_quantity=ordered_quantity,
            unit=unit,
            expected_at=expected_at,
            purchase_order_sequence=sequence,
            provisional_updated_at=as_of,
        )
        return self._record
