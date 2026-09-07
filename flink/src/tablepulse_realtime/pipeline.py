"""실시간 오퍼레이터의 인프로세스 배선.

두 runner가 공유하는 단일 dataflow 정의다:

* ``tests`` 는 :class:`CollectingSink` 로 직접 구동한다(빠름, 클러스터 불필요).
* ``main`` 은 같은 오퍼레이터 객체를 PyFlink keyed process function 안에 다시
  얹으며, in-memory dict을 keyed state로, collecting sink를 DynamoDB sink로 바꾼다.

여기서 keying은 평범한 dict로 흉내낸다. 실제 의미(key별 격리, event_id dedup,
시퀀스 연속성, settled base + live delta)는 여기가 아니라 오퍼레이터 클래스에 있다.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

from tablepulse_realtime.config import Config
from tablepulse_realtime.dedup import EventIdDedup
from tablepulse_realtime.inventory import InventoryProjector, MovementKind
from tablepulse_realtime.projections import (
    ProjectionWrite,
    inventory_state_write,
    purchase_order_state_write,
)
from tablepulse_realtime.purchase_orders import PurchaseOrderProjector
from tablepulse_realtime.reconciliation import (
    ReconciliationAccumulator,
    RecordOutcome,
    window_start_ms,
)
from tablepulse_realtime.sales import (
    StoreMenuSalesAggregator,
    StoreSalesAggregator,
    order_projection_writes,
)
from tablepulse_realtime.sequence import DEFAULT_GAP_GRACE_MS
from tablepulse_realtime.settlement import SettlementMessage, parse_settlement_record
from tablepulse_realtime.wire import RejectReason, WireEvent, WireReject, parse_record

_MOVEMENT_KIND = {
    "inventory_consumed": MovementKind.CONSUMPTION,
    "inventory_received": MovementKind.RECEIPT,
}


def _epoch_ms(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass
class RealtimePipeline:
    sink: object  # .apply(ProjectionWrite) -> bool 를 가진 무엇이든
    config: Config = field(default_factory=Config)
    # projection 갱신 시각(``provisional_updated_at``). processing time라서
    # 오래된 at-least-once 재시도는 항상 freshness guard에서 진다.
    clock: Callable[[], datetime] = _utc_now
    _dedup: EventIdDedup = field(default_factory=EventIdDedup)
    _store_sales: dict[str, StoreSalesAggregator] = field(default_factory=dict)
    _menu_sales: dict[tuple[str, str], StoreMenuSalesAggregator] = field(
        default_factory=dict
    )
    _inventory: dict[tuple[str, str], InventoryProjector] = field(default_factory=dict)
    _purchase_orders: dict[str, PurchaseOrderProjector] = field(default_factory=dict)
    _recon: dict[tuple[str, str], ReconciliationAccumulator] = field(
        default_factory=dict
    )

    # -- 이벤트 스트림 --------------------------------------------------

    def process_event(self, raw: bytes | str) -> list[ProjectionWrite]:
        as_of = self.clock()
        parsed = parse_record(raw)
        if isinstance(parsed, WireReject):
            self._account_reject(parsed)
            return []

        if self._dedup.is_duplicate(parsed.event_id):
            self._account(parsed, RecordOutcome.DUPLICATE)
            return []

        self._account(parsed, RecordOutcome.ACCEPTED)

        if parsed.event_type == "order_created":
            writes = self._handle_order(parsed, as_of)
        elif parsed.event_type in _MOVEMENT_KIND:
            writes = self._handle_movement(parsed, as_of)
        elif parsed.event_type == "purchase_order_created":
            writes = self._handle_purchase_order(parsed, as_of)
        else:
            writes = []

        self._emit(writes)
        return writes

    def _handle_order(
        self, event: WireEvent, as_of: datetime
    ) -> list[ProjectionWrite]:
        store_id = str(event.data["store_id"])
        store_agg = self._store_sales.setdefault(
            store_id, StoreSalesAggregator(store_timezone=self.config.store_timezone)
        )
        menu_scoped = {
            menu_id: self._menu_sales.setdefault(
                (store_id, menu_id),
                StoreMenuSalesAggregator(
                    store_timezone=self.config.store_timezone
                ),
            )
            for menu_id in (str(i["menu_id"]) for i in event.data["items"])
        }
        return order_projection_writes(
            store_agg=store_agg,
            menu_aggs=menu_scoped,
            store_id=store_id,
            order_id=str(event.data["order_id"]),
            items=list(event.data["items"]),
            total_amount=int(event.data["total_amount"]),
            occurred_at=event.occurred_at,
            event_time_ms=_epoch_ms(event.occurred_at),
            as_of=as_of,
            store_timezone=self.config.store_timezone,
        )

    def _handle_movement(
        self, event: WireEvent, as_of: datetime
    ) -> list[ProjectionWrite]:
        store_id = str(event.data["store_id"])
        ingredient_id = str(event.data["ingredient_id"])
        projector = self._inventory_for(store_id, ingredient_id)
        kind = _MOVEMENT_KIND[event.event_type]
        qty_field = (
            "consumed_quantity"
            if kind is MovementKind.CONSUMPTION
            else "received_quantity"
        )
        record = projector.apply_event(
            store_id=store_id,
            ingredient_id=ingredient_id,
            kind=kind,
            sequence=int(event.data["inventory_sequence"]),
            consumed_or_received_quantity=event.data[qty_field],
            occurred_at=event.occurred_at,
            event_time_ms=_epoch_ms(event.occurred_at),
            unit=str(event.data["unit"]),
            as_of=as_of,
            remaining_quantity=event.data.get("remaining_quantity"),
        )
        if record is None:
            return []
        return [inventory_state_write(record)]

    def _handle_purchase_order(
        self, event: WireEvent, as_of: datetime
    ) -> list[ProjectionWrite]:
        data = event.data
        purchase_order_id = str(data["purchase_order_id"])
        projector = self._purchase_orders.setdefault(
            purchase_order_id, PurchaseOrderProjector()
        )
        record = projector.apply_event(
            store_id=str(data["store_id"]),
            purchase_order_id=purchase_order_id,
            supplier_id=str(data["supplier_id"]),
            ingredient_id=str(data["ingredient_id"]),
            ordered_quantity=data["ordered_quantity"],
            unit=str(data["unit"]),
            expected_at=data["expected_at"],
            sequence=int(data["purchase_order_sequence"]),
            as_of=as_of,
        )
        return [] if record is None else [purchase_order_state_write(record)]

    # -- settlement 스트림 -------------------------------------------

    def process_settlement(self, raw: bytes | str) -> list[ProjectionWrite]:
        parsed = parse_settlement_record(raw)
        if isinstance(parsed, WireReject):
            return []
        return self._apply_settlement(parsed, self.clock())

    def _apply_settlement(
        self, message: SettlementMessage, as_of: datetime
    ) -> list[ProjectionWrite]:
        projector = self._inventory_for(message.store_id, message.ingredient_id)
        record = projector.apply_settlement(
            message,
            store_id=message.store_id,
            ingredient_id=message.ingredient_id,
            as_of=as_of,
        )
        if record is None:  # 오래된 version
            return []
        # settlement 값은 inventory_realtime_state 아이템에 embed되어 함께 나감
        writes = [inventory_state_write(record)]
        self._emit(writes)
        return writes

    # -- reconciliation 윈도우 ------------------------------------

    def close_reconciliation_window(
        self, store_id: str, ingredient_id: str, ingested_at_ms: int
    ) -> ProjectionWrite | None:
        acc = self._recon.get((store_id, ingredient_id))
        if acc is None:
            return None
        projector = self._inventory.get((store_id, ingredient_id))
        max_seen = projector.max_seen_sequence if projector else 0
        contiguous = projector.last_contiguous_sequence if projector else 0
        gaps = projector.unresolved_gap_count if projector else 0
        write = acc.close_window_write(
            window_start_ms(ingested_at_ms),
            max_seen_sequence=max_seen,
            last_contiguous_sequence=contiguous,
            unresolved_gap_count=gaps,
            ttl_seconds=self.config.recon_window_ttl_seconds,
        )
        self.sink.apply(write)
        return write

    # -- 헬퍼 -----------------------------------------------

    def _inventory_for(self, store_id: str, ingredient_id: str) -> InventoryProjector:
        key = (store_id, ingredient_id)
        projector = self._inventory.get(key)
        if projector is None:
            projector = InventoryProjector(
                grace_ms=self.config.sequence_gap_grace_ms or DEFAULT_GAP_GRACE_MS
            )
            self._inventory[key] = projector
        return projector

    def _account(self, event: WireEvent, outcome: RecordOutcome) -> None:
        if event.event_type not in _MOVEMENT_KIND:
            return  # recon 윈도우 grain은 (store_id, ingredient_id)
        store_id = str(event.data["store_id"])
        ingredient_id = str(event.data["ingredient_id"])
        acc = self._recon.setdefault(
            (store_id, ingredient_id),
            ReconciliationAccumulator(store_id, ingredient_id),
        )
        ingested = event.ingested_at or event.occurred_at
        acc.observe(_epoch_ms(ingested), outcome)

    def _account_reject(self, reject: WireReject) -> None:
        # 파싱조차 안 된 reject는 key에 귀속시킬 수 없다. store/ingredient를 아직
        # 디코드할 수 있는 contract reject만 센다. 귀속 불가한 reject는 main에서
        # metric으로 노출한다.
        reason = (
            RecordOutcome.PARSE_REJECT
            if reject.reason is RejectReason.PARSE
            else RecordOutcome.CONTRACT_REJECT
        )
        key = _try_key(reject.raw)
        if key is None:
            return
        store_id, ingredient_id = key
        acc = self._recon.setdefault(
            (store_id, ingredient_id),
            ReconciliationAccumulator(store_id, ingredient_id),
        )
        # reject 시각을 모르면 orphan으로 넘긴다 — accumulator가 다음에 닫히는
        # 윈도우에 outcome과 함께 흡수한다. 카운트에서 유실되지 않는다.
        acc.observe(_try_ingested_ms(reject.raw), reason)

    def _emit(self, writes: list[ProjectionWrite]) -> None:
        for write in writes:
            self.sink.apply(write)

    # -- 테스트용 introspection ---------------------------------

    @property
    def duplicate_count(self) -> int:
        return self._dedup.duplicate_count


def _try_key(raw: bytes) -> tuple[str, str] | None:
    try:
        data = json.loads(raw).get("data", {})
        return str(data["store_id"]), str(data["ingredient_id"])
    except (ValueError, TypeError, KeyError, AttributeError):
        return None


def _try_ingested_ms(raw: bytes) -> int | None:
    try:
        value = json.loads(raw)["ingested_at"]
        return _epoch_ms(datetime.fromisoformat(value))
    except (ValueError, TypeError, KeyError):
        return None
