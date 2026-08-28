"""Restaurant operating schedule."""

from datetime import time

from app.core.schedule import DailySchedule, OperatingState, SchedulePeriod


def create_restaurant_schedule() -> DailySchedule:
    """Create the standard restaurant schedule used by the initial domain."""
    return DailySchedule(
        (
            SchedulePeriod(time(11, 0), time(15, 0), OperatingState.OPEN),
            SchedulePeriod(time(15, 0), time(17, 0), OperatingState.BREAK),
            SchedulePeriod(time(17, 0), time(21, 30), OperatingState.OPEN),
        )
    )
