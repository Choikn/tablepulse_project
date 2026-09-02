import random
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from app.core.clock import HistoricalClock
from app.core.event import EventEnvelope
from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.historical import RestaurantHistoricalGenerator
from app.domains.restaurant.inventory import (
    InsufficientInventoryError,
    InventoryState,
    load_initial_inventory,
)
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.domains.restaurant.profile import (
    MenuDemandProfile,
    MenuSeasonalWeightProfile,
    Season,
    create_menu_demand_profile,
)
from app.domains.restaurant.sales import SalesInventoryProcessor
from app.domains.restaurant.scenarios import (
    InitialInventoryOverride,
    RestaurantScenario,
    ScenarioName,
    ScenarioSchedule,
    ScenarioTrafficProfile,
    ScenarioWindow,
    SupplierDelayWindow,
    TemporaryClosureWindow,
    apply_initial_inventory_overrides,
    create_restaurant_scenario,
    customer_demand_scenario,
)
from app.traffic.controller import TrafficController
from app.traffic.profile import ConstantTrafficProfile

SEOUL = ZoneInfo("Asia/Seoul")
START_AT = datetime(2026, 8, 26, 18, tzinfo=SEOUL)
END_AT = START_AT + timedelta(hours=2)


def _scenario() -> RestaurantScenario:
    return RestaurantScenario(
        ScenarioName.DEMAND_DROP,
        traffic_windows=(ScenarioWindow(START_AT, END_AT, "STORE-001", 0.5),),
        menu_windows=(ScenarioWindow(START_AT, END_AT, "STORE-001", 0.3, "MENU-001"),),
    )


def test_scenario_window_start_is_inclusive_and_end_is_exclusive() -> None:
    window = ScenarioWindow(START_AT, END_AT, "STORE-001", 0.5)

    assert window.is_active_at(START_AT)
    assert window.is_active_at(END_AT - timedelta(microseconds=1))
    assert not window.is_active_at(END_AT)


def test_supplier_delay_window_is_targeted_and_uses_half_open_range() -> None:
    window = SupplierDelayWindow(START_AT, END_AT, "SUP-001", 5)
    scenario = RestaurantScenario(
        ScenarioName.SUPPLIER_DELAY, supplier_delay_windows=(window,)
    )

    assert scenario.additional_days_at("SUP-001", START_AT) == 5
    assert scenario.additional_days_at("SUP-002", START_AT) == 0
    assert scenario.additional_days_at("SUP-001", END_AT) == 0


def test_temporary_closure_overrides_only_the_target_store_schedule() -> None:
    closure = TemporaryClosureWindow(START_AT, END_AT, "STORE-001")
    scenario = RestaurantScenario(
        ScenarioName.TEMPORARY_CLOSURE, temporary_closure_windows=(closure,)
    )

    class OpenSchedule:
        def can_generate_at(self, simulation_time: datetime) -> bool:
            return True

    target = ScenarioSchedule("STORE-001", OpenSchedule(), scenario)
    other = ScenarioSchedule("STORE-002", OpenSchedule(), scenario)
    normal = ScenarioSchedule(
        "STORE-001", OpenSchedule(), create_restaurant_scenario("normal")
    )

    assert not target.can_generate_at(START_AT)
    assert other.can_generate_at(START_AT)
    assert normal.can_generate_at(START_AT)
    assert target.can_generate_at(END_AT)

    target_controller = TrafficController(target, ConstantTrafficProfile(10))
    other_controller = TrafficController(other, ConstantTrafficProfile(10))

    assert target_controller.rate_at(START_AT) == 0
    assert other_controller.rate_at(START_AT) == 10


def test_closure_blocks_historical_sales_but_not_procurement_events() -> None:
    closure = RestaurantScenario(
        ScenarioName.TEMPORARY_CLOSURE,
        temporary_closure_windows=(
            TemporaryClosureWindow(START_AT, END_AT, "STORE-001"),
        ),
    )
    occurred_at = START_AT
    receipt = EventEnvelope(
        "1.0",
        "receipt-001",
        "inventory_received",
        "restaurant",
        "historical-generator",
        occurred_at,
        "run-001",
        {"store_id": "STORE-001"},
    )
    reorder = EventEnvelope(
        "1.0",
        "po-001",
        "purchase_order_created",
        "restaurant",
        "historical-generator",
        occurred_at,
        "run-001",
        {"store_id": "STORE-001"},
    )

    class OpenSchedule:
        def can_generate_at(self, simulation_time: datetime) -> bool:
            return True

    class NoSales:
        def generate(self, store_id: str, when: datetime) -> EventEnvelope:
            raise AssertionError("closure must prevent order generation")

    class NoSalesProcessor:
        def process(self, order: EventEnvelope) -> tuple[EventEnvelope, ...]:
            raise AssertionError("closure must prevent inventory consumption")

    class Procurement:
        def __init__(self) -> None:
            self._received = False
            self._reordered = False

        def receive_due(self, when: datetime) -> tuple[EventEnvelope, ...]:
            del when
            if self._received:
                return ()
            self._received = True
            return (receipt,)

        def evaluate_reorders(
            self, when: datetime, run_id: str
        ) -> tuple[EventEnvelope, ...]:
            del when, run_id
            if self._reordered:
                return ()
            self._reordered = True
            return (reorder,)

    controller = TrafficController(
        ScenarioSchedule("STORE-001", OpenSchedule(), closure),
        ConstantTrafficProfile(60),
    )
    historical = RestaurantHistoricalGenerator(
        HistoricalClock(START_AT, START_AT),
        {"STORE-001": controller},
        NoSales(),
        NoSalesProcessor(),
        Procurement(),
        random.Random(42),
        "run-001",
    )

    events = list(historical.generate())

    assert [event.event_type for event in events] == [
        "inventory_received",
        "purchase_order_created",
    ]


def test_store_drop_changes_traffic_without_changing_menu_weight() -> None:
    scenario = _scenario()
    traffic = ScenarioTrafficProfile("STORE-001", ConstantTrafficProfile(10), scenario)
    menu_profile = MenuDemandProfile(
        {"STORE-001": {"MENU-001": 0.35}}, scenario_modifier=scenario
    )

    assert traffic.rate_at(START_AT) == 5.0
    assert traffic.rate_at(END_AT) == 10.0
    assert menu_profile.weight_for("STORE-001", "MENU-001", START_AT) == 0.105


def test_menu_modifier_and_seasonal_modifier_are_multiplied() -> None:
    scenario = _scenario()
    winter_scenario = RestaurantScenario(
        ScenarioName.DEMAND_DROP,
        menu_windows=(
            ScenarioWindow(
                datetime(2026, 1, 1, 18, tzinfo=SEOUL),
                datetime(2026, 1, 1, 20, tzinfo=SEOUL),
                "STORE-001",
                0.3,
                "MENU-001",
            ),
        ),
    )
    profile = MenuDemandProfile(
        {"STORE-001": {"MENU-001": 0.35}},
        MenuSeasonalWeightProfile({"MENU-001": {Season.WINTER: 1.30}}),
        winter_scenario,
    )

    assert profile.weight_for(
        "STORE-001", "MENU-001", datetime(2026, 1, 1, 18, tzinfo=SEOUL)
    ) == pytest.approx(0.35 * 1.30 * 0.3)
    assert scenario.menu_weight_multiplier_at("STORE-001", "MENU-001", START_AT) < 1


def test_spike_multiplier_increases_store_and_menu_demand() -> None:
    scenario = RestaurantScenario(
        ScenarioName.DEMAND_SPIKE,
        traffic_windows=(ScenarioWindow(START_AT, END_AT, "STORE-001", 1.5),),
        menu_windows=(ScenarioWindow(START_AT, END_AT, "STORE-001", 1.8, "MENU-001"),),
    )
    traffic = ScenarioTrafficProfile("STORE-001", ConstantTrafficProfile(10), scenario)

    assert traffic.rate_at(START_AT) == 15.0
    assert scenario.menu_weight_multiplier_at("STORE-001", "MENU-001", START_AT) == 1.8


def test_normal_scenario_matches_unmodified_profile_behavior() -> None:
    normal = create_restaurant_scenario("normal")
    baseline_traffic = ConstantTrafficProfile(10)
    scenario_traffic = ScenarioTrafficProfile("STORE-001", baseline_traffic, normal)
    baseline_menu = MenuDemandProfile({"STORE-001": {"MENU-001": 0.35}})
    scenario_menu = MenuDemandProfile(
        {"STORE-001": {"MENU-001": 0.35}}, scenario_modifier=normal
    )

    assert scenario_traffic.rate_at(START_AT) == baseline_traffic.rate_at(START_AT)
    assert scenario_menu.weight_for("STORE-001", "MENU-001", START_AT) == (
        baseline_menu.weight_for("STORE-001", "MENU-001", START_AT)
    )


def test_customer_demand_scenario_excludes_operational_windows() -> None:
    scenario = RestaurantScenario(
        ScenarioName.SUPPLIER_DELAY,
        traffic_windows=(ScenarioWindow(START_AT, END_AT, "STORE-001", 1.5),),
        menu_windows=(ScenarioWindow(START_AT, END_AT, "STORE-001", 1.8, "MENU-001"),),
        initial_inventory_overrides=(
            InitialInventoryOverride("STORE-001", "ING-001", Decimal("100")),
        ),
        supplier_delay_windows=(SupplierDelayWindow(START_AT, END_AT, "SUP-001", 5),),
        temporary_closure_windows=(
            TemporaryClosureWindow(START_AT, END_AT, "STORE-001"),
        ),
    )

    demand = customer_demand_scenario(scenario)

    assert demand.store_traffic_multiplier_at("STORE-001", START_AT) == 1.5
    assert demand.menu_weight_multiplier_at("STORE-001", "MENU-001", START_AT) == 1.8
    assert demand.initial_inventory_overrides == ()
    assert demand.supplier_delay_windows == ()
    assert demand.temporary_closure_windows == ()


def test_stockout_override_preserves_inventory_and_suppresses_consumption() -> None:
    master_data = load_restaurant_master_data()
    scenario = RestaurantScenario(
        ScenarioName.STOCKOUT,
        initial_inventory_overrides=(
            InitialInventoryOverride("STORE-001", "ING-001", Decimal("100")),
        ),
    )
    inventory = InventoryState.from_initial_inventory(
        master_data,
        apply_initial_inventory_overrides(load_initial_inventory(), scenario),
    )
    order = EventEnvelope(
        "1.0",
        "order-001",
        "order_created",
        "restaurant",
        "historical-generator",
        START_AT,
        "run-001",
        {
            "order_id": "order-001",
            "store_id": "STORE-001",
            "items": [{"menu_id": "MENU-001", "quantity": 1, "unit_price": 9300}],
            "total_amount": 9300,
        },
    )
    processor = SalesInventoryProcessor(master_data, inventory, random.Random(42))

    with pytest.raises(InsufficientInventoryError):
        processor.process(order)

    assert inventory.balance_for("STORE-001", "ING-001").quantity == Decimal("100")
    assert inventory.balance_for("STORE-001", "ING-002").quantity == Decimal("40000")


def test_same_seed_and_scenario_produce_same_order_sequence() -> None:
    master_data = load_restaurant_master_data()
    scenario = _scenario()

    def events(seed: int) -> list[EventEnvelope]:
        generator = RestaurantOrderGenerator(
            master_data,
            create_menu_demand_profile(master_data, scenario),
            random.Random(seed),
            "run-001",
        )
        return [generator.generate("STORE-001", START_AT) for _ in range(20)]

    assert events(42) == events(42)
