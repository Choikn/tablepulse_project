"""projection 레코드 빌더, sink, DynamoDB 인자 매핑 테스트."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from tablepulse_realtime.projections import (
    InventoryStateRecord,
    PurchaseOrderStateRecord,
    ReconciliationWindowRecord,
    StoreMenuSalesRecord,
    StoreSalesRecord,
    inventory_state_write,
    purchase_order_state_write,
    reconciliation_window_write,
    store_menu_sales_write,
    store_sales_write,
)
from tablepulse_realtime.sinks.collecting import CollectingSink
from tablepulse_realtime.sinks.dynamodb import build_update_item_args

AS_OF = datetime(2026, 9, 3, 3, 0, 0, tzinfo=UTC)


def _inventory(**over: object) -> InventoryStateRecord:
    base = dict(
        store_id="STORE-001",
        ingredient_id="ING-001",
        current_quantity_projection=Decimal("4850.00"),
        unit="g",
        recent_consumption_quantity_1h=Decimal("150.0"),
        last_applied_sequence=42,
        settled_sequence=40,
        settled_quantity=Decimal("5000.00"),
        settlement_version=7,
        provisional_updated_at=AS_OF,
    )
    base.update(over)
    return InventoryStateRecord(**base)  # type: ignore[arg-type]


def test_inventory_key_embeds_settlement_fields() -> None:
    write = inventory_state_write(_inventory())
    assert write.pk == "STORE#STORE-001"
    assert write.sk == "INGREDIENT#ING-001"
    assert write.guard is not None
    assert write.guard.attr == "provisional_updated_at"
    item = write.to_item()
    # settlement 값은 별도 아이템이 아니라 여기 embed
    assert item["settled_sequence"] == 40
    assert item["settled_quantity"] == Decimal("5000.00")
    assert item["settlement_version"] == 7


def test_purchase_order_projection_key_and_sequence() -> None:
    write = purchase_order_state_write(
        PurchaseOrderStateRecord(
            store_id="STORE-001",
            purchase_order_id="po-001",
            supplier_id="SUP-001",
            ingredient_id="ING-001",
            ordered_quantity=Decimal("5000.00"),
            unit="g",
            expected_at=datetime(2026, 9, 4, 8, tzinfo=AS_OF.tzinfo),
            purchase_order_sequence=1,
            provisional_updated_at=AS_OF,
        )
    )
    assert write.pk == "STORE#STORE-001"
    assert write.sk == "PO#po-001"
    assert write.to_item()["dataset"] == "purchase_order_realtime_state"


def test_reconciliation_window_key() -> None:
    r = reconciliation_window_write(
        ReconciliationWindowRecord(
            store_id="STORE-001",
            ingredient_id="ING-001",
            window_start=datetime(2026, 9, 3, 3, 0, tzinfo=UTC),
            raw_source_count=10,
            accounted_count=10,
            accepted_count=8,
            duplicate_count=1,
            parse_reject_count=1,
            contract_reject_count=0,
            max_seen_sequence=50,
            last_contiguous_sequence=48,
            unresolved_gap_count=1,
            ttl=1_800_000_000,
        )
    )
    assert r.pk == "RECON#STORE#STORE-001#INGREDIENT#ING-001"
    assert r.sk == "WINDOW#2026-09-03T03:00"
    assert r.to_item()["ttl"] == 1_800_000_000
    assert r.guard.attr == "raw_source_count"


def test_sales_keys_share_store_pk_no_date() -> None:
    s = store_sales_write(StoreSalesRecord("STORE-001", 7, 184, 2_148_000, AS_OF))
    assert s.pk == "STORE#STORE-001"
    assert s.sk == "SALES"

    m = store_menu_sales_write(
        StoreMenuSalesRecord(
            store_id="STORE-001",
            menu_id="MENU-007",
            business_day="2026-09-03",
            today_quantity_sold=3,
            today_order_count=2,
            today_sales_amount=36000,
            provisional_updated_at=AS_OF,
        )
    )
    assert m.pk == "STORE#STORE-001"
    assert m.sk == "MENU#MENU-007"  # 날짜는 key가 아니라 속성
    assert m.to_item()["business_day"] == "2026-09-03"

    sales_item = s.to_item()
    assert sales_item["business_day"] == ""


def test_to_item_serializes_datetime_and_keeps_decimal() -> None:
    item = inventory_state_write(_inventory()).to_item()
    assert item["provisional_updated_at"] == "2026-09-03T03:00:00+00:00"
    assert isinstance(item["current_quantity_projection"], Decimal)
    assert item["PK"] == "STORE#STORE-001"


def test_to_item_rejects_float() -> None:
    write = inventory_state_write(
        _inventory(current_quantity_projection=4850.0)  # type: ignore[arg-type]
    )
    with pytest.raises(TypeError):
        write.to_item()


def test_collecting_sink_drops_stale_write() -> None:
    sink = CollectingSink()
    fresh = inventory_state_write(_inventory(provisional_updated_at=AS_OF))
    older = inventory_state_write(
        _inventory(
            provisional_updated_at=AS_OF.replace(hour=2),
            current_quantity_projection=Decimal("1.0"),
        )
    )

    assert sink.apply(fresh) is True
    assert sink.apply(older) is False  # guard가 더 오래된 write를 거부

    stored = sink.item("STORE#STORE-001", "INGREDIENT#ING-001")
    assert stored["current_quantity_projection"] == Decimal("4850.00")


def test_collecting_sink_applies_newer_write() -> None:
    sink = CollectingSink()
    sink.apply(store_sales_write(StoreSalesRecord("STORE-001", 1, 1, 9000, AS_OF)))
    sink.apply(
        store_sales_write(
            StoreSalesRecord("STORE-001", 2, 2, 18000, AS_OF.replace(minute=5))
        )
    )
    stored = sink.item("STORE#STORE-001", "SALES")
    assert stored["today_order_count"] == 2


def test_build_update_item_args_has_guard_condition() -> None:
    write = inventory_state_write(_inventory())
    args = build_update_item_args(write)
    assert args["Key"] == {"PK": "STORE#STORE-001", "SK": "INGREDIENT#ING-001"}
    assert args["UpdateExpression"].startswith("SET ")
    assert (
        "attribute_not_exists(#guard) OR #guard < :guard"
        in args["ConditionExpression"]
    )
    assert args["ExpressionAttributeNames"]["#guard"] == "provisional_updated_at"
    assert "PK" not in args["ExpressionAttributeNames"].values()
