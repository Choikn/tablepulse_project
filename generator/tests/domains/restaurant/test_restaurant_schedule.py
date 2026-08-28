from datetime import datetime
from zoneinfo import ZoneInfo

from app.core.schedule import OperatingState
from app.domains.restaurant.schedule import create_restaurant_schedule

SEOUL = ZoneInfo("Asia/Seoul")


def test_restaurant_schedule_has_open_break_and_closed_boundaries() -> None:
    schedule = create_restaurant_schedule()

    assert (
        schedule.status_at(datetime(2026, 1, 1, 11, 0, tzinfo=SEOUL))
        is OperatingState.OPEN
    )
    assert (
        schedule.status_at(datetime(2026, 1, 1, 15, 0, tzinfo=SEOUL))
        is OperatingState.BREAK
    )
    assert not schedule.can_generate_at(datetime(2026, 1, 1, 16, 59, tzinfo=SEOUL))
    assert (
        schedule.status_at(datetime(2026, 1, 1, 21, 30, tzinfo=SEOUL))
        is OperatingState.CLOSED
    )
