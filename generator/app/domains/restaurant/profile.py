"""Restaurant store-traffic and menu-demand profiles."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, time
from enum import StrEnum
from typing import Protocol

from app.domains.restaurant.models import Area, RestaurantMasterData, Store, StoreSize


class MenuDemandScenarioModifier(Protocol):
    """Provides deterministic scenario modifiers for menu demand."""

    def menu_weight_multiplier_at(
        self, store_id: str, menu_id: str, simulation_time: datetime
    ) -> float: ...


class Season(StrEnum):
    """Simple month-based seasons used by restaurant demand policies."""

    SPRING = "spring"
    SUMMER = "summer"
    AUTUMN = "autumn"
    WINTER = "winter"


def season_at(simulation_time: datetime) -> Season:
    """Return the season for simulation time without consulting wall-clock time."""
    if simulation_time.month in (3, 4, 5):
        return Season.SPRING
    if simulation_time.month in (6, 7, 8):
        return Season.SUMMER
    if simulation_time.month in (9, 10, 11):
        return Season.AUTUMN
    return Season.WINTER


class SeasonalFactorProfile:
    """Seasonal multiplier for total store traffic; missing seasons are neutral."""

    def __init__(self, factors: Mapping[Season, float]) -> None:
        if any(factor < 0 for factor in factors.values()):
            msg = "seasonal factor must be non-negative"
            raise ValueError(msg)
        self._factors = dict(factors)

    def factor_at(self, simulation_time: datetime) -> float:
        return self._factors.get(season_at(simulation_time), 1.0)


class MenuSeasonalWeightProfile:
    """Per-menu seasonal modifiers applied after a store's base menu weight."""

    def __init__(self, modifiers_by_menu: Mapping[str, Mapping[Season, float]]) -> None:
        self._modifiers_by_menu = {
            menu_id: dict(modifiers) for menu_id, modifiers in modifiers_by_menu.items()
        }
        for menu_id, modifiers in self._modifiers_by_menu.items():
            if any(modifier < 0 for modifier in modifiers.values()):
                msg = f"seasonal menu modifiers must be non-negative: {menu_id}"
                raise ValueError(msg)

    def modifier_at(self, menu_id: str, simulation_time: datetime) -> float:
        modifiers = self._modifiers_by_menu.get(menu_id)
        if modifiers is None:
            return 1.0
        return modifiers.get(season_at(simulation_time), 1.0)


# Restaurant demand policy, separate from immutable master-data seed files.
DEFAULT_STORE_SEASONAL_FACTORS: dict[Season, float] = {
    Season.SPRING: 1.00,
    Season.SUMMER: 0.95,
    Season.AUTUMN: 1.02,
    Season.WINTER: 1.05,
}
DEFAULT_MENU_SEASONAL_MODIFIERS: dict[str, dict[Season, float]] = {
    "MENU-001": {Season.WINTER: 1.30, Season.SUMMER: 0.75},
    "MENU-004": {Season.WINTER: 0.40, Season.SUMMER: 1.80},
}
STORE_SIZE_BASE_RATES: dict[StoreSize, float] = {
    StoreSize.SMALL: 0.01,
    StoreSize.MEDIUM: 0.015,
    StoreSize.LARGE: 0.02,
}
DEFAULT_MENU_BASE_WEIGHTS: dict[str, float] = {
    "MENU-001": 0.50,
    "MENU-002": 0.15,
    "MENU-003": 0.20,
    "MENU-004": 0.10,
    "MENU-005": 0.05,
}


def create_default_store_seasonal_profile() -> SeasonalFactorProfile:
    """Create the restaurant's baseline total-traffic seasonal policy."""
    return SeasonalFactorProfile(DEFAULT_STORE_SEASONAL_FACTORS)


def create_default_menu_seasonal_profile() -> MenuSeasonalWeightProfile:
    """Create the restaurant's baseline menu-demand seasonal policy."""
    return MenuSeasonalWeightProfile(DEFAULT_MENU_SEASONAL_MODIFIERS)


@dataclass(frozen=True, slots=True)
class TrafficPeriod:
    """A daily time range with a traffic multiplier."""

    start: time
    end: time
    multiplier: float

    def __post_init__(self) -> None:
        if self.start >= self.end:
            msg = "traffic period start must be earlier than end"
            raise ValueError(msg)
        if self.multiplier < 0:
            msg = "traffic multiplier must be non-negative"
            raise ValueError(msg)

    def contains(self, value: time) -> bool:
        return self.start <= value < self.end


class HourFactorProfile:
    """Returns a time-of-day factor using explicit time ranges."""

    def __init__(self, periods: tuple[TrafficPeriod, ...]) -> None:
        self._periods = tuple(sorted(periods, key=lambda period: period.start))
        _validate_non_overlapping(self._periods)

    def factor_at(self, simulation_time: datetime) -> float:
        current_time = simulation_time.timetz().replace(tzinfo=None)
        for period in self._periods:
            if period.contains(current_time):
                return period.multiplier
        return 1.0


class WeekdayFactorProfile:
    """Returns a weekday factor; unspecified weekdays remain neutral."""

    def __init__(self, factors: Mapping[int, float]) -> None:
        for weekday, factor in factors.items():
            if weekday not in range(7):
                msg = "weekday must be between 0 (Monday) and 6 (Sunday)"
                raise ValueError(msg)
            if factor < 0:
                msg = "weekday factor must be non-negative"
                raise ValueError(msg)
        self._factors = dict(factors)

    def factor_at(self, simulation_time: datetime) -> float:
        return self._factors.get(simulation_time.weekday(), 1.0)


class RestaurantTrafficProfile:
    """TrafficProfile implementation for one restaurant store."""

    def __init__(
        self,
        base_rate: float,
        hour_factors: HourFactorProfile,
        weekday_factors: WeekdayFactorProfile,
        seasonal_factors: SeasonalFactorProfile | None = None,
    ) -> None:
        if base_rate < 0:
            msg = "base_rate must be non-negative"
            raise ValueError(msg)
        self._base_rate = base_rate
        self._hour_factors = hour_factors
        self._weekday_factors = weekday_factors
        self._seasonal_factors = seasonal_factors

    def rate_at(self, simulation_time: datetime) -> float:
        return (
            self._base_rate
            * self._hour_factors.factor_at(simulation_time)
            * self._weekday_factors.factor_at(simulation_time)
            * (
                self._seasonal_factors.factor_at(simulation_time)
                if self._seasonal_factors is not None
                else 1.0
            )
        )


class AreaDemandTrafficProfile:
    """Adds an Area's synthetic baseline without changing menu preference."""

    def __init__(self, base_profile: RestaurantTrafficProfile, area: Area) -> None:
        self._base_profile = base_profile
        self._area = area

    def rate_at(self, simulation_time: datetime) -> float:
        weekday_factor = (
            self._area.weekday_demand_index
            if simulation_time.weekday() < 5
            else self._area.weekend_demand_index
        )
        current_time = simulation_time.timetz().replace(tzinfo=None)
        meal_factor = (
            self._area.lunch_demand_index
            if time(11, 30) <= current_time < time(15)
            else self._area.dinner_demand_index
            if time(17) <= current_time < time(21, 30)
            else 1.0
        )
        return (
            self._base_profile.rate_at(simulation_time) * weekday_factor * meal_factor
        )


class MenuDemandProfile:
    """Store-specific menu-selection weights, independent of store traffic."""

    def __init__(
        self,
        weights_by_store: Mapping[str, Mapping[str, float]],
        seasonal_weights: MenuSeasonalWeightProfile | None = None,
        scenario_modifier: MenuDemandScenarioModifier | None = None,
    ) -> None:
        self._weights_by_store = {
            store_id: dict(weights) for store_id, weights in weights_by_store.items()
        }
        for store_id, weights in self._weights_by_store.items():
            if not weights:
                msg = f"menu demand weights are empty for store: {store_id}"
                raise ValueError(msg)
            if any(weight < 0 for weight in weights.values()):
                msg = f"menu demand weights must be non-negative for store: {store_id}"
                raise ValueError(msg)
        self._seasonal_weights = seasonal_weights
        self._scenario_modifier = scenario_modifier

    def weight_for(
        self,
        store_id: str,
        menu_id: str,
        simulation_time: datetime | None = None,
    ) -> float:
        try:
            base_weight = self._weights_by_store[store_id][menu_id]
        except KeyError as error:
            msg = f"menu demand weight is not configured for {store_id}/{menu_id}"
            raise ValueError(msg) from error
        if simulation_time is None:
            return base_weight
        seasonal_modifier = (
            self._seasonal_weights.modifier_at(menu_id, simulation_time)
            if self._seasonal_weights is not None
            else 1.0
        )
        scenario_modifier = (
            self._scenario_modifier.menu_weight_multiplier_at(
                store_id, menu_id, simulation_time
            )
            if self._scenario_modifier is not None
            else 1.0
        )
        return base_weight * seasonal_modifier * scenario_modifier


def create_menu_demand_profile(
    master_data: RestaurantMasterData,
    scenario_modifier: MenuDemandScenarioModifier | None = None,
) -> MenuDemandProfile:
    """Build every Store's valid menu weights from shared menu policy data."""
    weights_by_store: dict[str, dict[str, float]] = {}
    for store in master_data.stores:
        weights = {
            store_menu.menu_id: DEFAULT_MENU_BASE_WEIGHTS[store_menu.menu_id]
            for store_menu in master_data.store_menus
            if store_menu.store_id == store.store_id and store_menu.is_active
        }
        if weights:
            weights_by_store[store.store_id] = weights
    return MenuDemandProfile(
        weights_by_store,
        create_default_menu_seasonal_profile(),
        scenario_modifier,
    )


def create_default_traffic_profile(base_rate: float) -> RestaurantTrafficProfile:
    """Create the baseline store-traffic policy for one restaurant store."""
    return RestaurantTrafficProfile(
        base_rate=base_rate,
        hour_factors=HourFactorProfile(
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
        seasonal_factors=create_default_store_seasonal_profile(),
    )


def create_store_traffic_profile(store: Store, area: Area) -> AreaDemandTrafficProfile:
    """Build deterministic Store traffic from size and Area baseline features."""
    return AreaDemandTrafficProfile(
        create_default_traffic_profile(STORE_SIZE_BASE_RATES[store.store_size]), area
    )


def _validate_non_overlapping(periods: tuple[TrafficPeriod, ...]) -> None:
    for previous, current in zip(periods, periods[1:], strict=False):
        if previous.end > current.start:
            msg = "traffic periods must not overlap"
            raise ValueError(msg)
