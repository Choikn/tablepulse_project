import random
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from app.core.clock import HistoricalClock
from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.historical import (
    HistoricalStoreLifecycle,
    RestaurantHistoricalGenerator,
    create_historical_inventory_state,
)
from app.domains.restaurant.inventory import (
    InitialInventoryItem,
    InventoryState,
    load_initial_inventory,
)
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.domains.restaurant.procurement import (
    ProcurementProcessor,
    load_reorder_policies,
    load_supplier_lead_time_policies,
)
from app.domains.restaurant.profile import (
    create_menu_demand_profile,
    create_store_traffic_profile,
)
from app.domains.restaurant.sales import SalesInventoryProcessor
from app.domains.restaurant.snapshot import HistoricalOperationalSnapshot
from app.traffic.controller import TrafficController
from app.traffic.profile import ConstantTrafficProfile

SEOUL = ZoneInfo("Asia/Seoul")


class AlwaysOpenSchedule:
    def can_generate_at(self, simulation_time: datetime) -> bool:
        return True


def _historical(
    start_at: datetime,
    end_at: datetime,
    initial_items: tuple[InitialInventoryItem, ...] | None = None,
) -> RestaurantHistoricalGenerator:
    master_data = load_restaurant_master_data()
    inventory, lifecycle = create_historical_inventory_state(
        master_data,
        load_initial_inventory() if initial_items is None else initial_items,
    )
    rng = random.Random(42)
    return RestaurantHistoricalGenerator(
        HistoricalClock(start_at, end_at),
        {
            store.store_id: TrafficController(
                AlwaysOpenSchedule(), ConstantTrafficProfile(0)
            )
            for store in master_data.stores
        },
        RestaurantOrderGenerator(
            master_data, create_menu_demand_profile(master_data), rng, "phase-b"
        ),
        SalesInventoryProcessor(master_data, inventory, rng),
        ProcurementProcessor(
            master_data,
            inventory,
            load_reorder_policies(),
            load_supplier_lead_time_policies(),
            rng,
        ),
        rng,
        "phase-b",
        store_lifecycle=lifecycle,
    )


def test_late_open_store_has_no_runtime_state_or_procurement_before_opening() -> None:
    master_data = load_restaurant_master_data()
    low_inventory = tuple(
        replace(item, quantity=Decimal("100"))
        if item.store_id == "STORE-002" and item.ingredient_id == "ING-001"
        else item
        for item in load_initial_inventory()
    )
    start_at = datetime(2026, 7, 9, 23, 58, tzinfo=SEOUL)
    end_at = datetime(2026, 7, 10, 0, 1, tzinfo=SEOUL)
    historical = _historical(start_at, end_at, low_inventory)

    events = tuple(historical.generate())
    snapshot = historical.final_snapshot()

    assert master_data.stores[1].opened_at.isoformat() == "2026-07-10"
    store_two_events = [
        event for event in events if event.data.get("store_id") == "STORE-002"
    ]
    assert store_two_events
    assert all(
        event.occurred_at.date() >= master_data.stores[1].opened_at
        for event in store_two_events
    )
    assert {event.event_type for event in store_two_events} == {
        "purchase_order_created"
    }
    assert any(item.store_id == "STORE-002" for item in snapshot.inventory)
    assert any(
        item.store_id == "STORE-002" for item in snapshot.pending_purchase_orders
    )


def test_snapshot_excludes_unopened_state_and_completed_purchase_orders(
    tmp_path,
) -> None:
    low_inventory = tuple(
        replace(item, quantity=Decimal("100"))
        if item.store_id == "STORE-001" and item.ingredient_id == "ING-001"
        else item
        for item in load_initial_inventory()
    )
    start_at = datetime(2026, 1, 1, tzinfo=SEOUL)
    historical = _historical(
        start_at, start_at + timedelta(days=3) - timedelta(minutes=1), low_inventory
    )

    purchase_order_times: dict[str, datetime] = {}
    receipt_ids: set[str] = set()
    for event in historical.generate():
        if event.event_type == "purchase_order_created":
            purchase_order_id = event.data["purchase_order_id"]
            assert isinstance(purchase_order_id, str)
            purchase_order_times[purchase_order_id] = event.occurred_at
        if event.event_type == "inventory_received":
            purchase_order_id = event.data["purchase_order_id"]
            assert isinstance(purchase_order_id, str)
            receipt_ids.add(purchase_order_id)
            assert purchase_order_times[purchase_order_id] < event.occurred_at
    snapshot = historical.final_snapshot()
    path = tmp_path / "snapshot.json"
    snapshot.write(path)

    assert receipt_ids
    assert not snapshot.pending_purchase_orders
    assert {item.store_id for item in snapshot.inventory} == {"STORE-001"}
    assert {item.store_id for item in snapshot.inventory_policies} == {"STORE-001"}
    assert snapshot.inventory_policies == tuple(
        policy for policy in load_reorder_policies() if policy.store_id == "STORE-001"
    )
    assert (
        HistoricalOperationalSnapshot.load(path).to_json_bytes()
        == snapshot.to_json_bytes()
    )


def test_snapshot_requires_complete_stream_consumption() -> None:
    historical = _historical(
        datetime(2026, 1, 1, tzinfo=SEOUL), datetime(2026, 1, 1, tzinfo=SEOUL)
    )

    with pytest.raises(RuntimeError, match="must be consumed"):
        historical.final_snapshot()


def test_inactive_store_never_activates_runtime_inventory() -> None:
    master_data = load_restaurant_master_data()
    stores = tuple(
        replace(store, is_active=False) if store.store_id == "STORE-002" else store
        for store in master_data.stores
    )
    templates = InventoryState.initial_balances(master_data, load_initial_inventory())
    lifecycle = HistoricalStoreLifecycle(stores, templates)
    inventory = InventoryState(())

    active_store_ids = lifecycle.activate_and_select(
        datetime(2026, 8, 1, tzinfo=SEOUL), inventory
    )

    assert active_store_ids == frozenset({"STORE-001"})
    assert {balance.store_id for balance in inventory.balances()} == {"STORE-001"}


def test_store_traffic_is_derived_from_store_size_and_area_baseline() -> None:
    master_data = load_restaurant_master_data()
    area = master_data.areas[0]
    medium_store, small_store = master_data.stores
    lunch = datetime(2026, 1, 5, 12, tzinfo=SEOUL)

    assert create_store_traffic_profile(medium_store, area).rate_at(lunch) > (
        create_store_traffic_profile(small_store, area).rate_at(lunch)
    )


def test_menu_profile_has_positive_weight_for_every_active_store_menu() -> None:
    master_data = load_restaurant_master_data()
    profile = create_menu_demand_profile(master_data)

    for store_menu in master_data.store_menus:
        if store_menu.is_active:
            assert profile.weight_for(store_menu.store_id, store_menu.menu_id) > 0
