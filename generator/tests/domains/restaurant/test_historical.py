import random
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from app.core.clock import HistoricalClock
from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.historical import RestaurantHistoricalGenerator
from app.domains.restaurant.inventory import InventoryState, load_initial_inventory
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.domains.restaurant.procurement import (
    ProcurementProcessor,
    load_reorder_policies,
    load_supplier_lead_time_policies,
)
from app.domains.restaurant.profile import MenuDemandProfile
from app.domains.restaurant.sales import SalesInventoryProcessor
from app.traffic.controller import TrafficController
from app.traffic.profile import ConstantTrafficProfile

SEOUL = ZoneInfo("Asia/Seoul")


class AlwaysOpenSchedule:
    def can_generate_at(self, simulation_time: datetime) -> bool:
        return True


class NeverOpenSchedule:
    def can_generate_at(self, simulation_time: datetime) -> bool:
        return False


def _weights() -> dict[str, dict[str, float]]:
    return {
        "STORE-001": {
            "MENU-001": 0.35,
            "MENU-002": 0.20,
            "MENU-003": 0.30,
            "MENU-004": 0.15,
            "MENU-005": 0.10,
        },
        "STORE-002": {"MENU-001": 0.30, "MENU-002": 0.25, "MENU-003": 0.45},
    }


def _generator(
    start_at: datetime,
    end_at: datetime,
    seed: int,
    schedule: object,
    rate: float,
    interval: timedelta = timedelta(minutes=1),
) -> RestaurantHistoricalGenerator:
    master_data = load_restaurant_master_data()
    inventory = InventoryState.from_initial_inventory(
        master_data, load_initial_inventory()
    )
    rng = random.Random(seed)
    return RestaurantHistoricalGenerator(
        clock=HistoricalClock(start_at, end_at),
        traffic_by_store={
            store.store_id: TrafficController(schedule, ConstantTrafficProfile(rate))
            for store in master_data.stores
        },
        order_generator=RestaurantOrderGenerator(
            master_data, MenuDemandProfile(_weights()), rng, "simulation-001"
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
        run_id="simulation-001",
        interval=interval,
    )


def test_historical_generation_streams_orders_and_recipe_consumption() -> None:
    start_at = datetime(2026, 1, 5, 12, 0, tzinfo=SEOUL)
    events = _generator(
        start_at, start_at + timedelta(minutes=4), 42, AlwaysOpenSchedule(), 5.0
    ).generate()

    assert iter(events) is events
    generated = list(events)
    orders = [event for event in generated if event.event_type == "order_created"]
    consumption_events = [
        event for event in generated if event.event_type == "inventory_consumed"
    ]

    assert orders
    assert consumption_events
    assert all(
        start_at <= event.occurred_at < start_at + timedelta(minutes=5)
        for event in generated
    )
    assert {event.source for event in generated} == {"historical-generator"}
    order_ids = {event.data["order_id"] for event in orders}
    assert {event.data["order_id"] for event in consumption_events} <= order_ids


def test_historical_orders_are_distributed_and_ordered_within_five_minute_bucket() -> (
    None
):
    start_at = datetime(2026, 1, 5, 12, 0, tzinfo=SEOUL)
    events = list(
        _generator(
            start_at,
            start_at,
            42,
            AlwaysOpenSchedule(),
            5.0,
            interval=timedelta(minutes=5),
        ).generate()
    )
    order_times = [
        event.occurred_at for event in events if event.event_type == "order_created"
    ]

    assert len(order_times) > 1
    assert all(
        start_at <= occurred_at < start_at + timedelta(minutes=5)
        for occurred_at in order_times
    )
    assert order_times == sorted(order_times)
    assert len(set(order_times)) > 1
    assert all(occurred_at.tzinfo == SEOUL for occurred_at in order_times)
    assert [event.occurred_at for event in events] == sorted(
        event.occurred_at for event in events
    )


def test_historical_generation_respects_schedule_availability() -> None:
    start_at = datetime(2026, 1, 5, 12, 0, tzinfo=SEOUL)
    events = list(
        _generator(
            start_at, start_at + timedelta(minutes=4), 42, NeverOpenSchedule(), 5.0
        ).generate()
    )

    assert not [event for event in events if event.event_type == "order_created"]
    assert not [event for event in events if event.event_type == "inventory_consumed"]


def test_historical_generation_is_reproducible_for_same_seed_and_period() -> None:
    start_at = datetime(2026, 1, 5, 12, 0, tzinfo=SEOUL)
    first = list(
        _generator(
            start_at, start_at + timedelta(minutes=10), 7, AlwaysOpenSchedule(), 1.2
        ).generate()
    )
    second = list(
        _generator(
            start_at, start_at + timedelta(minutes=10), 7, AlwaysOpenSchedule(), 1.2
        ).generate()
    )

    assert first == second


def test_historical_arrivals_scale_rate_by_simulation_bucket_duration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    expected_counts: list[float] = []
    monkeypatch.setattr(
        "app.domains.restaurant.historical.poisson_sample",
        lambda expected_count, rng: expected_counts.append(expected_count) or 0,
    )

    class NoProcurement:
        def receive_due(self, when: datetime) -> tuple[object, ...]:
            return ()

        def evaluate_reorders(self, when: datetime, run_id: str) -> tuple[object, ...]:
            return ()

    start_at = datetime(2026, 1, 5, 12, tzinfo=SEOUL)
    generator = RestaurantHistoricalGenerator(
        HistoricalClock(start_at, start_at),
        {
            "STORE-001": TrafficController(
                AlwaysOpenSchedule(), ConstantTrafficProfile(2.0)
            )
        },
        object(),
        object(),
        NoProcurement(),
        random.Random(42),
        "simulation-001",
        interval=timedelta(seconds=30),
    )

    assert list(generator.generate()) == []
    assert expected_counts == [1.0]
