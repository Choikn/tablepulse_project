"""Traffic profile contracts."""

from __future__ import annotations

from datetime import datetime
from typing import Protocol


class TrafficProfile(Protocol):
    """Returns the domain's expected event rate at a simulation time.

    Future domain profiles can compose base rate and temporal, scenario, and
    stochastic factors internally without changing this interface.
    """

    def rate_at(self, simulation_time: datetime) -> float:
        """Return a non-negative expected event rate."""


class ConstantTrafficProfile:
    """A minimal profile useful before domain-specific patterns are introduced."""

    def __init__(self, rate: float) -> None:
        if rate < 0:
            msg = "rate must be non-negative"
            raise ValueError(msg)
        self._rate = rate

    def rate_at(self, simulation_time: datetime) -> float:
        return self._rate
