"""``order_created`` 로부터 만드는 실시간 매출 projection.

grain 두 개:
  * ``store_realtime_sales``      — ``store_id`` 로 keyed
  * ``store_menu_realtime_sales`` — ``(store_id, menu_id)`` 로 keyed

``recent_*_5m`` 는 event-time rolling 5분 윈도우. ``today_*`` 는 매장 timezone의
영업일 경계에서 리셋된다. 여기 있는 값은 전부 ``order_created`` 만으로 도출된다
— dimension lookup / broadcast state 없음.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from zoneinfo import ZoneInfo

from tablepulse_realtime.projections import (
    StoreMenuSalesRecord,
    StoreSalesRecord,
    store_menu_sales_write,
    store_sales_write,
)

FIVE_MIN_MS = 300_000
DEFAULT_STORE_TZ = "Asia/Seoul"


def business_day(occurred_at: datetime, store_timezone: str) -> str:
    return occurred_at.astimezone(ZoneInfo(store_timezone)).date().isoformat()


@dataclass(slots=True)
class StoreSalesAggregator:
    store_timezone: str = DEFAULT_STORE_TZ
    _recent: deque[int] = field(default_factory=deque)  # 주문 event_time_ms
    _day: str | None = None
    today_order_count: int = 0
    today_sales_amount: int = 0

    def apply_order(
        self,
        *,
        store_id: str,
        event_time_ms: int,
        occurred_at: datetime,
        total_amount: int,
        as_of: datetime,
    ) -> StoreSalesRecord:
        day = business_day(occurred_at, self.store_timezone)
        if day != self._day:
            self._day = day
            self.today_order_count = 0
            self.today_sales_amount = 0
        self.today_order_count += 1
        self.today_sales_amount += total_amount

        self._recent.append(event_time_ms)
        self._prune(event_time_ms)

        return StoreSalesRecord(
            store_id=store_id,
            recent_order_count_5m=len(self._recent),
            today_order_count=self.today_order_count,
            today_sales_amount=self.today_sales_amount,
            provisional_updated_at=as_of,
            business_day=day,
        )

    def recent_order_count_5m(self, now_ms: int) -> int:
        self._prune(now_ms)
        return len(self._recent)

    def _prune(self, now_ms: int) -> None:
        floor_ms = now_ms - FIVE_MIN_MS
        while self._recent and self._recent[0] <= floor_ms:
            self._recent.popleft()


@dataclass(slots=True)
class StoreMenuSalesAggregator:
    store_timezone: str = DEFAULT_STORE_TZ
    _day: str | None = None
    _order_ids: set[str] = field(default_factory=set)
    today_quantity_sold: int = 0
    today_order_count: int = 0
    today_sales_amount: int = 0

    def apply_item(
        self,
        *,
        store_id: str,
        menu_id: str,
        order_id: str,
        quantity: int,
        unit_price: int,
        occurred_at: datetime,
        as_of: datetime,
    ) -> StoreMenuSalesRecord:
        day = business_day(occurred_at, self.store_timezone)
        if day != self._day:
            self._day = day
            self._order_ids = set()
            self.today_quantity_sold = 0
            self.today_order_count = 0
            self.today_sales_amount = 0
        if order_id not in self._order_ids:
            self._order_ids.add(order_id)
            self.today_order_count += 1
        self.today_quantity_sold += quantity
        self.today_sales_amount += quantity * unit_price

        return StoreMenuSalesRecord(
            store_id=store_id,
            menu_id=menu_id,
            business_day=day,
            today_quantity_sold=self.today_quantity_sold,
            today_order_count=self.today_order_count,
            today_sales_amount=self.today_sales_amount,
            provisional_updated_at=as_of,
        )


def order_projection_writes(
    *,
    store_agg: StoreSalesAggregator,
    menu_aggs: dict[str, StoreMenuSalesAggregator],
    store_id: str,
    order_id: str,
    items: list[dict[str, object]],
    total_amount: int,
    occurred_at: datetime,
    event_time_ms: int,
    as_of: datetime,
    store_timezone: str = DEFAULT_STORE_TZ,
) -> list:
    """e2e 배선에서 쓰는 편의 fan-out (주문 1건 -> write N+1건)."""
    writes = [
        store_sales_write(
            store_agg.apply_order(
                store_id=store_id,
                event_time_ms=event_time_ms,
                occurred_at=occurred_at,
                total_amount=total_amount,
                as_of=as_of,
            )
        )
    ]
    for item in items:
        menu_id = str(item["menu_id"])
        agg = menu_aggs.setdefault(
            menu_id, StoreMenuSalesAggregator(store_timezone=store_timezone)
        )
        writes.append(
            store_menu_sales_write(
                agg.apply_item(
                    store_id=store_id,
                    menu_id=menu_id,
                    order_id=order_id,
                    quantity=int(item["quantity"]),
                    unit_price=int(item["unit_price"]),
                    occurred_at=occurred_at,
                    as_of=as_of,
                )
            )
        )
    return writes
