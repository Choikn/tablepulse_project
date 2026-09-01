"""Deterministic demand and low-inventory scenarios for the restaurant domain."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from app.core.schedule import Schedule
from app.domains.restaurant.inventory import InitialInventoryItem
from app.traffic.profile import TrafficProfile


class ScenarioName(StrEnum):
    NORMAL = "normal"
    DEMAND_DROP = "demand_drop"
    DEMAND_SPIKE = "demand_spike"
    STOCKOUT = "stockout"
    SUPPLIER_DELAY = "supplier_delay"
    TEMPORARY_CLOSURE = "temporary_closure"


def _require_aware(value: datetime, name: str) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = f"{name} must include timezone information"
        raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class ScenarioWindow:
    """A target-specific multiplier active over a simulation-time window."""

    start_at: datetime
    end_at: datetime
    target_store_id: str
    multiplier: float
    target_menu_id: str | None = None

    def __post_init__(self) -> None:
        _require_aware(self.start_at, "start_at")
        _require_aware(self.end_at, "end_at")
        if self.start_at >= self.end_at:
            msg = "scenario start_at must be earlier than end_at"
            raise ValueError(msg)
        if not self.target_store_id:
            msg = "scenario target_store_id must not be empty"
            raise ValueError(msg)
        if self.multiplier < 0:
            msg = "scenario multiplier must be non-negative"
            raise ValueError(msg)

    def is_active_at(self, simulation_time: datetime) -> bool:
        _require_aware(simulation_time, "simulation_time")
        return self.start_at <= simulation_time < self.end_at


@dataclass(frozen=True, slots=True)
class InitialInventoryOverride:
    """A deterministic low-inventory setup applied before simulation starts."""

    store_id: str
    ingredient_id: str
    quantity: Decimal

    def __post_init__(self) -> None:
        if not self.store_id or not self.ingredient_id:
            msg = "stockout override IDs must not be empty"
            raise ValueError(msg)
        if self.quantity < Decimal("0"):
            msg = "stockout override quantity must be non-negative"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class SupplierDelayWindow:
    """Supplier-specific lead-time delay active in simulation time."""

    start_at: datetime
    end_at: datetime
    supplier_id: str
    additional_lead_time_days: int

    def __post_init__(self) -> None:
        _require_aware(self.start_at, "start_at")
        _require_aware(self.end_at, "end_at")
        if self.start_at >= self.end_at:
            msg = "supplier delay start_at must be earlier than end_at"
            raise ValueError(msg)
        if not self.supplier_id:
            msg = "supplier delay supplier_id must not be empty"
            raise ValueError(msg)
        if self.additional_lead_time_days < 0:
            msg = "supplier delay days must be non-negative"
            raise ValueError(msg)

    def is_active_at(self, simulation_time: datetime) -> bool:
        _require_aware(simulation_time, "simulation_time")
        return self.start_at <= simulation_time < self.end_at


@dataclass(frozen=True, slots=True)
class TemporaryClosureWindow:
    """Store-specific sales closure active in simulation time."""

    start_at: datetime
    end_at: datetime
    store_id: str

    def __post_init__(self) -> None:
        _require_aware(self.start_at, "start_at")
        _require_aware(self.end_at, "end_at")
        if self.start_at >= self.end_at:
            msg = "temporary closure start_at must be earlier than end_at"
            raise ValueError(msg)
        if not self.store_id:
            msg = "temporary closure store_id must not be empty"
            raise ValueError(msg)

    def is_active_at(self, simulation_time: datetime) -> bool:
        _require_aware(simulation_time, "simulation_time")
        return self.start_at <= simulation_time < self.end_at


@dataclass(frozen=True, slots=True)
class RestaurantScenario:
    """Restaurant demand modifiers and optional initial inventory overrides."""

    name: ScenarioName
    traffic_windows: tuple[ScenarioWindow, ...] = ()
    menu_windows: tuple[ScenarioWindow, ...] = ()
    initial_inventory_overrides: tuple[InitialInventoryOverride, ...] = ()
    supplier_delay_windows: tuple[SupplierDelayWindow, ...] = ()
    temporary_closure_windows: tuple[TemporaryClosureWindow, ...] = ()

    def __post_init__(self) -> None:
        if any(window.target_menu_id is not None for window in self.traffic_windows):
            msg = "traffic scenario windows must not target a menu"
            raise ValueError(msg)
        if any(window.target_menu_id is None for window in self.menu_windows):
            msg = "menu scenario windows must target a menu"
            raise ValueError(msg)

    def store_traffic_multiplier_at(
        self, store_id: str, simulation_time: datetime
    ) -> float:
        return _active_multiplier(self.traffic_windows, store_id, None, simulation_time)

    def menu_weight_multiplier_at(
        self, store_id: str, menu_id: str, simulation_time: datetime
    ) -> float:
        return _active_multiplier(self.menu_windows, store_id, menu_id, simulation_time)

    def additional_days_at(self, supplier_id: str, simulation_time: datetime) -> int:
        return sum(
            window.additional_lead_time_days
            for window in self.supplier_delay_windows
            if window.supplier_id == supplier_id
            and window.is_active_at(simulation_time)
        )

    def is_store_closed_at(self, store_id: str, simulation_time: datetime) -> bool:
        return any(
            window.store_id == store_id and window.is_active_at(simulation_time)
            for window in self.temporary_closure_windows
        )


class ScenarioTrafficProfile:
    """Applies one RestaurantScenario's store factor to a traffic profile."""

    def __init__(
        self, store_id: str, base_profile: TrafficProfile, scenario: RestaurantScenario
    ) -> None:
        self._store_id = store_id
        self._base_profile = base_profile
        self._scenario = scenario

    def rate_at(self, simulation_time: datetime) -> float:
        return self._base_profile.rate_at(simulation_time) * (
            self._scenario.store_traffic_multiplier_at(self._store_id, simulation_time)
        )


def customer_demand_scenario(scenario: RestaurantScenario) -> RestaurantScenario:
    """Expose only customer-facing demand windows to Realtime Producer setup."""
    return RestaurantScenario(
        name=scenario.name,
        traffic_windows=scenario.traffic_windows,
        menu_windows=scenario.menu_windows,
    )


class ScenarioSchedule:
    """Applies a scenario closure without changing the base restaurant schedule."""

    def __init__(
        self, store_id: str, base_schedule: Schedule, scenario: RestaurantScenario
    ) -> None:
        self._store_id = store_id
        self._base_schedule = base_schedule
        self._scenario = scenario

    def can_generate_at(self, simulation_time: datetime) -> bool:
        return self._base_schedule.can_generate_at(
            simulation_time
        ) and not self._scenario.is_store_closed_at(self._store_id, simulation_time)


DEFAULT_SCENARIOS: Mapping[ScenarioName, RestaurantScenario] = {
    ScenarioName.NORMAL: RestaurantScenario(ScenarioName.NORMAL),
    ScenarioName.DEMAND_DROP: RestaurantScenario(
        ScenarioName.DEMAND_DROP,
        traffic_windows=(
            ScenarioWindow(
                datetime.fromisoformat("2026-08-26T18:00:00+09:00"),
                datetime.fromisoformat("2026-08-26T20:00:00+09:00"),
                "STORE-001",
                0.60,
            ),
        ),
        menu_windows=(
            ScenarioWindow(
                datetime.fromisoformat("2026-08-26T18:00:00+09:00"),
                datetime.fromisoformat("2026-08-26T20:00:00+09:00"),
                "STORE-001",
                0.30,
                "MENU-001",
            ),
        ),
    ),
    ScenarioName.DEMAND_SPIKE: RestaurantScenario(
        ScenarioName.DEMAND_SPIKE,
        traffic_windows=(
            ScenarioWindow(
                datetime.fromisoformat("2026-08-27T18:00:00+09:00"),
                datetime.fromisoformat("2026-08-27T20:00:00+09:00"),
                "STORE-001",
                1.50,
            ),
        ),
        menu_windows=(
            ScenarioWindow(
                datetime.fromisoformat("2026-08-27T18:00:00+09:00"),
                datetime.fromisoformat("2026-08-27T20:00:00+09:00"),
                "STORE-001",
                1.80,
                "MENU-001",
            ),
        ),
    ),
    ScenarioName.STOCKOUT: RestaurantScenario(
        ScenarioName.STOCKOUT,
        initial_inventory_overrides=(
            InitialInventoryOverride("STORE-001", "ING-001", Decimal("100")),
        ),
    ),
    ScenarioName.SUPPLIER_DELAY: RestaurantScenario(
        ScenarioName.SUPPLIER_DELAY,
        supplier_delay_windows=(
            SupplierDelayWindow(
                datetime.fromisoformat("2026-08-28T00:00:00+09:00"),
                datetime.fromisoformat("2026-08-31T00:00:00+09:00"),
                "SUP-001",
                5,
            ),
        ),
    ),
    ScenarioName.TEMPORARY_CLOSURE: RestaurantScenario(
        ScenarioName.TEMPORARY_CLOSURE,
        temporary_closure_windows=(
            TemporaryClosureWindow(
                datetime.fromisoformat("2026-08-29T12:00:00+09:00"),
                datetime.fromisoformat("2026-08-29T14:00:00+09:00"),
                "STORE-001",
            ),
        ),
    ),
}


def create_restaurant_scenario(name: str) -> RestaurantScenario:
    """Return one immutable named scenario without introducing random state."""
    try:
        return DEFAULT_SCENARIOS[ScenarioName(name)]
    except ValueError as error:
        msg = f"unsupported scenario: {name}"
        raise ValueError(msg) from error


def apply_initial_inventory_overrides(
    initial_items: tuple[InitialInventoryItem, ...], scenario: RestaurantScenario
) -> tuple[InitialInventoryItem, ...]:
    """Apply low-inventory setup without mutating seed data or state in place."""
    overrides = {
        (override.store_id, override.ingredient_id): override.quantity
        for override in scenario.initial_inventory_overrides
    }
    item_keys = {(item.store_id, item.ingredient_id) for item in initial_items}
    unknown_keys = set(overrides) - item_keys
    if unknown_keys:
        msg = f"stockout override references unknown inventory: {sorted(unknown_keys)}"
        raise ValueError(msg)
    return tuple(
        replace(item, quantity=overrides[(item.store_id, item.ingredient_id)])
        if (item.store_id, item.ingredient_id) in overrides
        else item
        for item in initial_items
    )


def _active_multiplier(
    windows: tuple[ScenarioWindow, ...],
    store_id: str,
    menu_id: str | None,
    simulation_time: datetime,
) -> float:
    multiplier = 1.0
    for window in windows:
        if (
            window.target_store_id == store_id
            and window.target_menu_id == menu_id
            and window.is_active_at(simulation_time)
        ):
            multiplier *= window.multiplier
    return multiplier
