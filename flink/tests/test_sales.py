"""order_created 매출 projection 테스트."""

from __future__ import annotations

from datetime import UTC, datetime

from tablepulse_realtime.sales import (
    StoreMenuSalesAggregator,
    StoreSalesAggregator,
    business_day,
    order_projection_writes,
)

# 2026-09-03 00:30 UTC == 2026-09-03 09:30 Asia/Seoul (KST 오전)
KST_MORNING = datetime(2026, 9, 3, 0, 30, tzinfo=UTC)
# 2026-09-03 16:00 UTC == 2026-09-04 01:00 Asia/Seoul (다음 영업일)
KST_PAST_MIDNIGHT = datetime(2026, 9, 3, 16, 0, tzinfo=UTC)
AS_OF = datetime(2026, 9, 3, 3, 0, tzinfo=UTC)


def test_business_day_uses_store_timezone() -> None:
    assert business_day(KST_MORNING, "Asia/Seoul") == "2026-09-03"
    assert business_day(KST_PAST_MIDNIGHT, "Asia/Seoul") == "2026-09-04"


def test_store_sales_accumulates_today_and_rolls_over() -> None:
    agg = StoreSalesAggregator(store_timezone="Asia/Seoul")

    r1 = agg.apply_order(
        store_id="STORE-001",
        event_time_ms=1000,
        occurred_at=KST_MORNING,
        total_amount=30000,
        as_of=AS_OF,
    )
    assert r1.today_order_count == 1
    assert r1.today_sales_amount == 30000
    assert r1.recent_order_count_5m == 1
    assert r1.business_day == "2026-09-03"

    r2 = agg.apply_order(
        store_id="STORE-001",
        event_time_ms=2000,
        occurred_at=KST_MORNING,
        total_amount=12000,
        as_of=AS_OF,
    )
    assert r2.today_order_count == 2
    assert r2.today_sales_amount == 42000

    # KST 자정을 넘으면 today_* 가 리셋된다
    r3 = agg.apply_order(
        store_id="STORE-001",
        event_time_ms=3000,
        occurred_at=KST_PAST_MIDNIGHT,
        total_amount=5000,
        as_of=AS_OF,
    )
    assert r3.today_order_count == 1
    assert r3.today_sales_amount == 5000


def test_recent_order_count_5m_is_event_time_rolling() -> None:
    agg = StoreSalesAggregator()
    agg.apply_order(
        store_id="S",
        event_time_ms=0,
        occurred_at=KST_MORNING,
        total_amount=1,
        as_of=AS_OF,
    )
    agg.apply_order(
        store_id="S",
        event_time_ms=120_000,
        occurred_at=KST_MORNING,
        total_amount=1,
        as_of=AS_OF,
    )
    assert agg.recent_order_count_5m(now_ms=200_000) == 2
    # 첫 주문 6분 뒤 -> 윈도우 밖으로 빠진다
    assert agg.recent_order_count_5m(now_ms=360_001) == 1


def test_menu_sales_counts_distinct_orders_and_totals() -> None:
    agg = StoreMenuSalesAggregator(store_timezone="Asia/Seoul")

    r1 = agg.apply_item(
        store_id="STORE-001",
        menu_id="MENU-007",
        order_id="ord-1",
        quantity=2,
        unit_price=12000,
        occurred_at=KST_MORNING,
        as_of=AS_OF,
    )
    assert r1.today_quantity_sold == 2
    assert r1.today_order_count == 1
    assert r1.today_sales_amount == 24000
    assert r1.business_day == "2026-09-03"

    # 같은 주문의 같은 메뉴 다른 라인 -> order count는 1 유지
    r2 = agg.apply_item(
        store_id="STORE-001",
        menu_id="MENU-007",
        order_id="ord-1",
        quantity=1,
        unit_price=12000,
        occurred_at=KST_MORNING,
        as_of=AS_OF,
    )
    assert r2.today_order_count == 1
    assert r2.today_quantity_sold == 3

    r3 = agg.apply_item(
        store_id="STORE-001",
        menu_id="MENU-007",
        order_id="ord-2",
        quantity=1,
        unit_price=12000,
        occurred_at=KST_MORNING,
        as_of=AS_OF,
    )
    assert r3.today_order_count == 2


def test_order_fan_out_produces_store_plus_per_menu_writes() -> None:
    writes = order_projection_writes(
        store_agg=StoreSalesAggregator(),
        menu_aggs={},
        store_id="STORE-001",
        order_id="ord-1",
        items=[
            {"menu_id": "MENU-001", "quantity": 2, "unit_price": 9000},
            {"menu_id": "MENU-007", "quantity": 1, "unit_price": 12000},
        ],
        total_amount=30000,
        occurred_at=KST_MORNING,
        event_time_ms=1000,
        as_of=AS_OF,
    )
    datasets = sorted(w.to_item()["dataset"] for w in writes)
    assert datasets == [
        "store_menu_realtime_sales",
        "store_menu_realtime_sales",
        "store_realtime_sales",
    ]
    # inventory/sales/menu-sales 전부 같은 PK(STORE#<id>), SK prefix로 구분
    assert {w.pk for w in writes} == {"STORE#STORE-001"}
    menu_keys = {
        w.sk for w in writes if w.to_item()["dataset"] == "store_menu_realtime_sales"
    }
    assert menu_keys == {"MENU#MENU-001", "MENU#MENU-007"}
