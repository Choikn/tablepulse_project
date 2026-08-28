"""Operating availability for a simulation entity."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time
from enum import StrEnum
from typing import Protocol


class OperatingState(StrEnum):
    """States a domain schedule may expose."""

    OPEN = "open"
    BREAK = "break"
    CLOSED = "closed"


class Schedule(Protocol):
    """Determines whether an entity may generate an event at a given time."""

    def can_generate_at(self, simulation_time: datetime) -> bool:
        """Return whether event generation is permitted."""


@dataclass(frozen=True, slots=True)
class SchedulePeriod:
    """A daily time range with an operating state.

    The end is exclusive so adjacent periods have unambiguous boundaries.
    """

    start: time
    end: time
    state: OperatingState

    def __post_init__(self) -> None:
        if self.start >= self.end:
            msg = "schedule period start must be earlier than end"
            raise ValueError(msg)

    def contains(self, value: time) -> bool:
        return self.start <= value < self.end


class DailySchedule:
    """Generic daily schedule; unspecified times are closed."""

    def __init__(self, periods: tuple[SchedulePeriod, ...]) -> None:
        self._periods = tuple(sorted(periods, key=lambda period: period.start))
        _validate_non_overlapping(self._periods)

    def status_at(self, simulation_time: datetime) -> OperatingState:
        current_time = simulation_time.timetz().replace(tzinfo=None)
        for period in self._periods:
            if period.contains(current_time):
                return period.state
        return OperatingState.CLOSED

    def can_generate_at(self, simulation_time: datetime) -> bool:
        return self.status_at(simulation_time) is OperatingState.OPEN


def _validate_non_overlapping(periods: tuple[SchedulePeriod, ...]) -> None:
    for previous, current in zip(periods, periods[1:], strict=False):
        if previous.end > current.start:
            msg = "schedule periods must not overlap"
            raise ValueError(msg)
