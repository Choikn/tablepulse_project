from datetime import datetime, time
from zoneinfo import ZoneInfo

import pytest

from app.core.schedule import DailySchedule, OperatingState, SchedulePeriod

SEOUL = ZoneInfo("Asia/Seoul")


def build_schedule() -> DailySchedule:
    return DailySchedule(
        (
            SchedulePeriod(time(11, 0), time(15, 0), OperatingState.OPEN),
            SchedulePeriod(time(15, 0), time(17, 0), OperatingState.BREAK),
            SchedulePeriod(time(17, 0), time(22, 0), OperatingState.OPEN),
        )
    )


@pytest.mark.parametrize(
    ("hour", "minute", "state", "can_generate"),
    [
        (10, 59, OperatingState.CLOSED, False),
        (11, 0, OperatingState.OPEN, True),
        (14, 59, OperatingState.OPEN, True),
        (15, 0, OperatingState.BREAK, False),
        (16, 59, OperatingState.BREAK, False),
        (17, 0, OperatingState.OPEN, True),
        (22, 0, OperatingState.CLOSED, False),
    ],
)
def test_daily_schedule_boundaries(
    hour: int, minute: int, state: OperatingState, can_generate: bool
) -> None:
    schedule = build_schedule()
    simulation_time = datetime(2026, 1, 1, hour, minute, tzinfo=SEOUL)

    assert schedule.status_at(simulation_time) is state
    assert schedule.can_generate_at(simulation_time) is can_generate


def test_daily_schedule_rejects_overlapping_periods() -> None:
    with pytest.raises(ValueError, match="must not overlap"):
        DailySchedule(
            (
                SchedulePeriod(time(11, 0), time(15, 0), OperatingState.OPEN),
                SchedulePeriod(time(14, 0), time(17, 0), OperatingState.BREAK),
            )
        )
