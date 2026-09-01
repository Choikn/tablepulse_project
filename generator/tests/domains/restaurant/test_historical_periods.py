"""Statistical validation for multi-day restaurant historical generation."""

import random
from collections import Counter
from collections.abc import Iterator
from datetime import datetime, time, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from app.core.clock import HistoricalClock
from app.core.event import EventEnvelope
from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.historical import RestaurantHistoricalGenerator
from app.domains.restaurant.inventory import InventoryState, load_initial_inventory
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.domains.restaurant.procurement import (
    ProcurementProcessor,
    load_reorder_policies,
    load_supplier_lead_time_policies,
)
from app.domains.restaurant.profile import (
    MenuDemandProfile,
    RestaurantTrafficProfile,
    TimeOfDayFactorProfile,
    TrafficPeriod,
    WeekdayFactorProfile,
    create_default_menu_seasonal_profile,
)
from app.domains.restaurant.sales import SalesInventoryProcessor
from app.domains.restaurant.schedule import create_restaurant_schedule
from app.traffic.controller import TrafficController

SEOUL = ZoneInfo("Asia/Seoul")
RUN_ID = "historical-validation"


def _menu_weights() -> dict[str, dict[str, float]]:
    return {
        "STORE-001": {
            "MENU-001": 0.50,
            "MENU-002": 0.15,
            "MENU-003": 0.20,
            "MENU-004": 0.10,
            "MENU-005": 0.05,
        },
        "STORE-002": {"MENU-001": 0.50, "MENU-002": 0.20, "MENU-003": 0.30},
    }


def _traffic_controller(base_rate: float) -> TrafficController:
    return TrafficController(
        create_restaurant_schedule(),
        RestaurantTrafficProfile(
            base_rate=base_rate,
            time_of_day_factors=TimeOfDayFactorProfile(
                (
                    TrafficPeriod(time(11), time(11, 30), 0.7),
                    TrafficPeriod(time(11, 30), time(13, 30), 2.2),
                    TrafficPeriod(time(13, 30), time(15), 1.0),
                    TrafficPeriod(time(17), time(18), 0.8),
                    TrafficPeriod(time(18), time(20), 2.0),
                    TrafficPeriod(time(20), time(21, 30), 1.2),
                )
            ),
            weekday_factors=WeekdayFactorProfile(
                {0: 0.85, 1: 0.95, 2: 1.0, 3: 1.05, 4: 1.30, 5: 1.40, 6: 1.20}
            ),
        ),
    )


def _runtime(
    start_at: datetime, end_at: datetime, seed: int
) -> tuple[RestaurantHistoricalGenerator, InventoryState]:
    master_data = load_restaurant_master_data()
    inventory = InventoryState.from_initial_inventory(
        master_data, load_initial_inventory()
    )
    rng = random.Random(seed)
    simulator = RestaurantHistoricalGenerator(
        clock=HistoricalClock(start_at, end_at),
        traffic_by_store={
            "STORE-001": _traffic_controller(0.06),
            "STORE-002": _traffic_controller(0.12),
        },
        order_generator=RestaurantOrderGenerator(
            master_data,
            MenuDemandProfile(_menu_weights(), create_default_menu_seasonal_profile()),
            rng,
            RUN_ID,
        ),
        sales_processor=SalesInventoryProcessor(master_data, inventory, rng),
        procurement_processor=ProcurementProcessor(
            master_data,
            inventory,
            load_reorder_policies(),
            load_supplier_lead_time_policies(),
            rng,
        ),
        rng=rng,
        run_id=RUN_ID,
    )
    return simulator, inventory


def _orders(events: Iterator[EventEnvelope]) -> Iterator[EventEnvelope]:
    return (event for event in events if event.event_type == "order_created")


def test_weekly_simulation_respects_schedule_and_weekday_pattern() -> None:
    start_at = datetime(2026, 1, 5, tzinfo=SEOUL)  # Monday
    end_at = start_at + timedelta(days=7) - timedelta(minutes=1)
    simulator, _ = _runtime(start_at, end_at, 42)
    order_events = list(_orders(simulator.generate()))

    assert order_events
    assert all(
        (time(11) <= event.occurred_at.timetz().replace(tzinfo=None) < time(15))
        or (time(17) <= event.occurred_at.timetz().replace(tzinfo=None) < time(21, 30))
        for event in order_events
    )

    controller = _traffic_controller(0.06)
    monday_lunch = datetime(2026, 1, 5, 12, tzinfo=SEOUL)
    friday_lunch = datetime(2026, 1, 9, 12, tzinfo=SEOUL)
    assert controller.rate_at(friday_lunch) > controller.rate_at(monday_lunch)


def test_monthly_streaming_statistics_show_traffic_and_menu_patterns() -> None:
    start_at = datetime(2026, 1, 1, tzinfo=SEOUL)
    end_at = start_at + timedelta(days=31) - timedelta(minutes=1)
    simulator, _ = _runtime(start_at, end_at, 42)

    orders_by_store: Counter[str] = Counter()
    orders_by_weekday: Counter[int] = Counter()
    menu_orders: Counter[str] = Counter()
    lunch_orders = dinner_orders = non_peak_orders = 0
    lunch_minutes = dinner_minutes = non_peak_minutes = 0
    for _ in range(31):
        lunch_minutes += 120  # 11:30 <= time < 13:30
        dinner_minutes += 120  # 18:00 <= time < 20:00
        non_peak_minutes += 210  # remaining open minutes

    for event in _orders(simulator.generate()):
        store_id = event.data["store_id"]
        assert isinstance(store_id, str)
        orders_by_store[store_id] += 1
        orders_by_weekday[event.occurred_at.weekday()] += 1
        items = event.data["items"]
        assert isinstance(items, list)
        for item in items:
            menu_id = item["menu_id"]
            assert isinstance(menu_id, str)
            menu_orders[menu_id] += 1
        current_time = event.occurred_at.timetz().replace(tzinfo=None)
        if time(11, 30) <= current_time < time(13, 30):
            lunch_orders += 1
        elif time(18) <= current_time < time(20):
            dinner_orders += 1
        else:
            non_peak_orders += 1

    assert lunch_orders / lunch_minutes > non_peak_orders / non_peak_minutes
    assert dinner_orders / dinner_minutes > non_peak_orders / non_peak_minutes
    assert orders_by_store["STORE-002"] > orders_by_store["STORE-001"]
    assert orders_by_weekday[4] / 5 > orders_by_weekday[0] / 4
    assert menu_orders["MENU-001"] > menu_orders["MENU-002"]
    assert menu_orders["MENU-001"] > menu_orders["MENU-004"]


def test_monthly_inventory_and_procurement_stay_consistent_while_streaming() -> None:
    start_at = datetime(2026, 1, 1, tzinfo=SEOUL)
    simulator, inventory = _runtime(
        start_at, start_at + timedelta(days=31) - timedelta(minutes=1), 99
    )
    initial_balances = {
        (item.store_id, item.ingredient_id): item.quantity
        for item in load_initial_inventory()
    }
    expected_balances = dict(initial_balances)
    pending_purchase_orders: dict[str, tuple[str, str]] = {}

    for event in simulator.generate():
        if event.event_type == "inventory_consumed":
            key = (event.data["store_id"], event.data["ingredient_id"])
            quantity = event.data["consumed_quantity"]
            remaining = event.data["remaining_quantity"]
            assert isinstance(key[0], str) and isinstance(key[1], str)
            assert isinstance(quantity, Decimal) and isinstance(remaining, Decimal)
            assert remaining == expected_balances[key] - quantity
            expected_balances[key] = remaining
        elif event.event_type == "purchase_order_created":
            key = (event.data["store_id"], event.data["ingredient_id"])
            purchase_order_id = event.data["purchase_order_id"]
            assert isinstance(key[0], str) and isinstance(key[1], str)
            assert isinstance(purchase_order_id, str)
            assert key not in pending_purchase_orders.values()
            pending_purchase_orders[purchase_order_id] = key
            # A PO changes pending state only; it must not change inventory.
            assert expected_balances[key] == inventory.balance_for(*key).quantity
        elif event.event_type == "inventory_received":
            purchase_order_id = event.data["purchase_order_id"]
            key = (event.data["store_id"], event.data["ingredient_id"])
            quantity = event.data["received_quantity"]
            remaining = event.data["remaining_quantity"]
            assert isinstance(purchase_order_id, str)
            assert isinstance(key[0], str) and isinstance(key[1], str)
            assert isinstance(quantity, Decimal) and isinstance(remaining, Decimal)
            assert pending_purchase_orders.pop(purchase_order_id) == key
            assert remaining == expected_balances[key] + quantity
            expected_balances[key] = remaining

    for key, quantity in expected_balances.items():
        assert quantity >= Decimal("0")
        assert inventory.balance_for(*key).quantity == quantity


def test_weekly_event_sequence_is_reproducible() -> None:
    start_at = datetime(2026, 1, 5, tzinfo=SEOUL)
    end_at = start_at + timedelta(days=7) - timedelta(minutes=1)
    first, _ = _runtime(start_at, end_at, 2026)
    second, _ = _runtime(start_at, end_at, 2026)

    assert list(first.generate()) == list(second.generate())


def test_six_month_streaming_shows_seasonal_menu_distribution() -> None:
    start_at = datetime(2026, 1, 1, tzinfo=SEOUL)
    end_at = datetime(2026, 7, 1, tzinfo=SEOUL) - timedelta(minutes=1)
    simulator, _ = _runtime(start_at, end_at, 2026)
    winter_orders: Counter[str] = Counter()
    summer_orders: Counter[str] = Counter()

    for event in _orders(simulator.generate()):
        items = event.data["items"]
        assert isinstance(items, list)
        if event.occurred_at.month in (1, 2):
            for item in items:
                menu_id = item["menu_id"]
                assert isinstance(menu_id, str)
                winter_orders[menu_id] += 1
        elif event.occurred_at.month == 6:
            for item in items:
                menu_id = item["menu_id"]
                assert isinstance(menu_id, str)
                summer_orders[menu_id] += 1

    winter_total = sum(winter_orders.values())
    summer_total = sum(summer_orders.values())
    assert winter_total and summer_total
    assert winter_orders["MENU-001"] / winter_total > (
        summer_orders["MENU-001"] / summer_total
    )
    assert summer_orders["MENU-004"] / summer_total > (
        winter_orders["MENU-004"] / winter_total
    )
