"""Simulation clocks independent of event generation pace."""

from __future__ import annotations

import time as time_module
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Protocol
from zoneinfo import ZoneInfo


class SimulationClock(Protocol):
    """Provides the current time in the simulation world."""

    def now(self) -> datetime:
        """Return the current simulation time."""


class RealtimeClock:
    """Simulation clock backed by the current time in a chosen timezone."""

    def __init__(self, timezone: ZoneInfo) -> None:
        self._timezone = timezone

    def now(self) -> datetime:
        return datetime.now(self._timezone)


class ScaledRealtimeClock:
    """Simulation clock accelerated from a fixed simulation start time.

    Unlike :class:`RealtimeClock`, this intentionally returns simulation time
    that can move faster than wall-clock time.  It is suitable for demos, not
    for events that must carry literal wall-clock timestamps.
    """

    def __init__(
        self,
        start_at: datetime,
        time_scale: float,
        monotonic: Callable[[], float] = time_module.monotonic,
    ) -> None:
        _require_aware(start_at, "start_at")
        if time_scale <= 0:
            msg = "time_scale must be positive"
            raise ValueError(msg)
        self._start_at = start_at
        self._time_scale = time_scale
        self._monotonic = monotonic
        self._started_at = monotonic()

    def now(self) -> datetime:
        elapsed_seconds = self._monotonic() - self._started_at
        return self._start_at + timedelta(seconds=elapsed_seconds * self._time_scale)


class HistoricalClock:
    """Manually advanced virtual clock for fast historical simulations."""

    def __init__(self, start_at: datetime, end_at: datetime) -> None:
        _require_aware(start_at, "start_at")
        _require_aware(end_at, "end_at")
        if start_at > end_at:
            msg = "start_at must be earlier than or equal to end_at"
            raise ValueError(msg)

        self._current = start_at
        self._end_at = end_at

    def now(self) -> datetime:
        return self._current

    @property
    def end_at(self) -> datetime:
        return self._end_at

    @property
    def is_finished(self) -> bool:
        return self._current == self._end_at

    def advance(self, delta: timedelta) -> datetime:
        """Advance virtual time without waiting in wall-clock time."""
        if delta <= timedelta():
            msg = "delta must be positive"
            raise ValueError(msg)

        next_time = self._current + delta
        if next_time > self._end_at:
            msg = "advance would move beyond end_at"
            raise ValueError(msg)

        self._current = next_time
        return self._current


def _require_aware(value: datetime, name: str) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = f"{name} must include timezone information"
        raise ValueError(msg)
