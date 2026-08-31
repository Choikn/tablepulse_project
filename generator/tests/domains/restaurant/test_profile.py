from datetime import datetime, time
from zoneinfo import ZoneInfo

import pytest

from app.domains.restaurant.profile import (
    MenuDemandProfile,
    MenuSeasonalWeightProfile,
    RestaurantTrafficProfile,
    Season,
    TimeOfDayFactorProfile,
    TrafficPeriod,
    WeekdayFactorProfile,
    create_default_traffic_profile,
    season_at,
)

SEOUL = ZoneInfo("Asia/Seoul")


def test_traffic_profile_multiplies_base_time_of_day_and_weekday_factors() -> None:
    profile = RestaurantTrafficProfile(
        base_rate=10.0,
        time_of_day_factors=TimeOfDayFactorProfile(
            (TrafficPeriod(time(11, 30), time(13, 30), 2.2),)
        ),
        weekday_factors=WeekdayFactorProfile({0: 0.85, 4: 1.3}),
    )

    monday_lunch = datetime(2026, 1, 5, 12, 0, tzinfo=SEOUL)
    friday_lunch = datetime(2026, 1, 9, 12, 0, tzinfo=SEOUL)

    assert profile.rate_at(monday_lunch) == pytest.approx(18.7)
    assert profile.rate_at(friday_lunch) == pytest.approx(28.6)


def test_time_of_day_factor_defaults_to_neutral_outside_defined_periods() -> None:
    profile = TimeOfDayFactorProfile(
        (TrafficPeriod(time(11, 30), time(13, 30), 2.2),)
    )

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


def test_seasonality_changes_menu_weights_but_not_store_traffic() -> None:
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
        TimeOfDayFactorProfile(()),
        WeekdayFactorProfile({}),
    )

    assert menu_profile.weight_for("STORE-001", "MENU-001", winter) > (
        menu_profile.weight_for("STORE-001", "MENU-001", summer)
    )
    assert menu_profile.weight_for("STORE-001", "MENU-004", summer) > (
        menu_profile.weight_for("STORE-001", "MENU-004", winter)
    )
    assert traffic_profile.rate_at(winter) == traffic_profile.rate_at(summer) == 1.0


def test_missing_seasonal_configuration_preserves_existing_behavior() -> None:
    winter = datetime(2026, 1, 5, 12, tzinfo=SEOUL)
    traffic_profile = RestaurantTrafficProfile(
        10.0, TimeOfDayFactorProfile(()), WeekdayFactorProfile({})
    )
    menu_profile = MenuDemandProfile({"STORE-001": {"MENU-001": 0.35}})

    assert traffic_profile.rate_at(winter) == 10.0
    assert menu_profile.weight_for("STORE-001", "MENU-001", winter) == 0.35


def test_default_time_of_day_profile_has_narrow_lunch_and_dinner_peaks() -> None:
    profile = create_default_traffic_profile(1.0)
    weekday = datetime(2026, 1, 7, tzinfo=SEOUL)  # Wednesday

    def rate_at(hour: int, minute: int = 0) -> float:
        return profile.rate_at(weekday.replace(hour=hour, minute=minute))

    assert rate_at(11) == 0.7
    assert rate_at(11, 30) == 1.4
    assert rate_at(12) == 2.3
    assert rate_at(13) == 1.7
    assert rate_at(13, 30) == 1.0
    assert rate_at(18) == 1.6
    assert rate_at(19) == 2.1
    assert rate_at(20) == 1.4
    assert rate_at(21) == 0.8
    assert rate_at(21, 30) == 1.0


def test_default_weekday_profile_keeps_weekend_high_and_monday_low() -> None:
    profile = create_default_traffic_profile(1.0)
    lunch = time(12)

    monday = datetime(2026, 1, 5, lunch.hour, lunch.minute, tzinfo=SEOUL)
    friday = datetime(2026, 1, 9, lunch.hour, lunch.minute, tzinfo=SEOUL)
    saturday = datetime(2026, 1, 10, lunch.hour, lunch.minute, tzinfo=SEOUL)

    assert profile.rate_at(friday) > profile.rate_at(monday)
    assert profile.rate_at(saturday) > profile.rate_at(friday)
    assert profile.rate_at(monday) < profile.rate_at(
        datetime(2026, 1, 7, lunch.hour, lunch.minute, tzinfo=SEOUL)
    )
