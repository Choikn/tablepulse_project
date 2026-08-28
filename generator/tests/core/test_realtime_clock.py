from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from app.core.clock import ScaledRealtimeClock

SEOUL = ZoneInfo("Asia/Seoul")


def test_scaled_realtime_clock_advances_from_monotonic_elapsed_time() -> None:
    ticks = iter((100.0, 102.5))
    start_at = datetime(2026, 1, 1, 12, tzinfo=SEOUL)
    clock = ScaledRealtimeClock(start_at, 4.0, monotonic=lambda: next(ticks))

    assert clock.now() == start_at + timedelta(seconds=10)


def test_scaled_realtime_clock_rejects_non_positive_scale() -> None:
    with pytest.raises(ValueError, match="time_scale must be positive"):
        ScaledRealtimeClock(datetime(2026, 1, 1, tzinfo=SEOUL), 0)
