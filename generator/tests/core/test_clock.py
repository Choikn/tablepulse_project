from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from app.core.clock import HistoricalClock, RealtimeClock

SEOUL = ZoneInfo("Asia/Seoul")


def test_realtime_clock_returns_an_aware_datetime_in_its_timezone() -> None:
    now = RealtimeClock(SEOUL).now()

    assert now.tzinfo == SEOUL


def test_historical_clock_advances_without_using_wall_clock() -> None:
    clock = HistoricalClock(
        datetime(2026, 1, 1, 0, 0, tzinfo=SEOUL),
        datetime(2026, 1, 1, 1, 0, tzinfo=SEOUL),
    )

    assert clock.now() == datetime(2026, 1, 1, 0, 0, tzinfo=SEOUL)
    assert clock.advance(timedelta(minutes=30)) == datetime(
        2026, 1, 1, 0, 30, tzinfo=SEOUL
    )
    assert not clock.is_finished


def test_historical_clock_enforces_end_boundary() -> None:
    clock = HistoricalClock(
        datetime(2026, 1, 1, 0, 0, tzinfo=SEOUL),
        datetime(2026, 1, 1, 1, 0, tzinfo=SEOUL),
    )

    clock.advance(timedelta(hours=1))

    assert clock.is_finished
    with pytest.raises(ValueError, match="beyond end_at"):
        clock.advance(timedelta(minutes=1))


def test_historical_clock_rejects_naive_times() -> None:
    with pytest.raises(ValueError, match="start_at must include timezone"):
        HistoricalClock(
            datetime(2026, 1, 1, 0, 0),
            datetime(2026, 1, 1, 1, 0, tzinfo=SEOUL),
        )
