from datetime import datetime, time
from zoneinfo import ZoneInfo

import pytest

from app.domains.restaurant.profile import (
    HourFactorProfile,
    MenuDemandProfile,
    MenuSeasonalWeightProfile,
    RestaurantTrafficProfile,
    Season,
    SeasonalFactorProfile,
    TrafficPeriod,
    WeekdayFactorProfile,
    season_at,
)

SEOUL = ZoneInfo("Asia/Seoul")


def test_traffic_profile_multiplies_base_hour_and_weekday_factors() -> None:
    profile = RestaurantTrafficProfile(
        base_rate=10.0,
        hour_factors=HourFactorProfile(
            (TrafficPeriod(time(11, 30), time(13, 30), 2.2),)
        ),
        weekday_factors=WeekdayFactorProfile({0: 0.85, 4: 1.3}),
    )

    monday_lunch = datetime(2026, 1, 5, 12, 0, tzinfo=SEOUL)
    friday_lunch = datetime(2026, 1, 9, 12, 0, tzinfo=SEOUL)

    assert profile.rate_at(monday_lunch) == pytest.approx(18.7)
    assert profile.rate_at(friday_lunch) == pytest.approx(28.6)


def test_hour_factor_defaults_to_neutral_outside_defined_periods() -> None:
    profile = HourFactorProfile((TrafficPeriod(time(11, 30), time(13, 30), 2.2),))

    assert profile.factor_at(datetime(2026, 1, 1, 14, 0, tzinfo=SEOUL)) == 1.0


def test_menu_demand_is_store_specific_and_requires_valid_weights() -> None:
    profile = MenuDemandProfile(
        {
            "STORE-001": {"MENU-001": 0.35, "MENU-003": 0.30},
            "STORE-002": {"MENU-001": 0.20, "MENU-003": 0.45},
        }
    )

    assert profile.weight_for("STORE-001", "MENU-001") == 0.35
    assert profile.weight_for("STORE-002", "MENU-001") == 0.20
    with pytest.raises(ValueError, match="not configured"):
        profile.weight_for("STORE-001", "MENU-999")


def test_months_map_to_the_expected_seasons() -> None:
    assert season_at(datetime(2026, 3, 1, tzinfo=SEOUL)) is Season.SPRING
    assert season_at(datetime(2026, 6, 1, tzinfo=SEOUL)) is Season.SUMMER
    assert season_at(datetime(2026, 9, 1, tzinfo=SEOUL)) is Season.AUTUMN
    assert season_at(datetime(2026, 12, 1, tzinfo=SEOUL)) is Season.WINTER
    assert season_at(datetime(2027, 2, 1, tzinfo=SEOUL)) is Season.WINTER


def test_seasonal_traffic_and_menu_weights_are_independent() -> None:
    winter = datetime(2026, 1, 5, 12, tzinfo=SEOUL)
    summer = datetime(2026, 7, 6, 12, tzinfo=SEOUL)
    menu_profile = MenuDemandProfile(
        {"STORE-001": {"MENU-001": 1.0, "MENU-004": 1.0}},
        MenuSeasonalWeightProfile(
            {
                "MENU-001": {Season.WINTER: 1.30, Season.SUMMER: 0.75},
                "MENU-004": {Season.WINTER: 0.40, Season.SUMMER: 1.80},
            }
        ),
    )
    traffic_profile = RestaurantTrafficProfile(
        1.0,
        HourFactorProfile(()),
        WeekdayFactorProfile({}),
        SeasonalFactorProfile({Season.WINTER: 1.05, Season.SUMMER: 0.95}),
    )

    assert menu_profile.weight_for("STORE-001", "MENU-001", winter) > (
        menu_profile.weight_for("STORE-001", "MENU-001", summer)
    )
    assert menu_profile.weight_for("STORE-001", "MENU-004", summer) > (
        menu_profile.weight_for("STORE-001", "MENU-004", winter)
    )
    assert traffic_profile.rate_at(winter) > traffic_profile.rate_at(summer)


def test_missing_seasonal_configuration_preserves_existing_behavior() -> None:
    winter = datetime(2026, 1, 5, 12, tzinfo=SEOUL)
    traffic_profile = RestaurantTrafficProfile(
        10.0, HourFactorProfile(()), WeekdayFactorProfile({})
    )
    menu_profile = MenuDemandProfile({"STORE-001": {"MENU-001": 0.35}})

    assert traffic_profile.rate_at(winter) == 10.0
    assert menu_profile.weight_for("STORE-001", "MENU-001", winter) == 0.35
