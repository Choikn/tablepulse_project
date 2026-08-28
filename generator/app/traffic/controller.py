"""Combines schedule availability with a domain traffic profile."""

from __future__ import annotations

from datetime import datetime

from app.core.schedule import Schedule
from app.traffic.profile import TrafficProfile


class TrafficController:
    """Calculates the final permitted event rate for a simulation time."""

    def __init__(self, schedule: Schedule, profile: TrafficProfile) -> None:
        self._schedule = schedule
        self._profile = profile

    def rate_at(self, simulation_time: datetime) -> float:
        """Return zero when generation is unavailable, otherwise profile rate."""
        if not self._schedule.can_generate_at(simulation_time):
            return 0.0

        rate = self._profile.rate_at(simulation_time)
        if rate < 0:
            msg = "TrafficProfile.rate_at() must return a non-negative value"
            raise ValueError(msg)
        return rate
