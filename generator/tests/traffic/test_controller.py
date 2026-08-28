from datetime import datetime

import pytest

from app.traffic.controller import TrafficController
from app.traffic.profile import ConstantTrafficProfile


class AvailabilitySchedule:
    def __init__(self, available: bool) -> None:
        self._available = available
        self.received_time: datetime | None = None

    def can_generate_at(self, simulation_time: datetime) -> bool:
        self.received_time = simulation_time
        return self._available


class RecordingProfile:
    def __init__(self, rate: float) -> None:
        self._rate = rate
        self.received_time: datetime | None = None

    def rate_at(self, simulation_time: datetime) -> float:
        self.received_time = simulation_time
        return self._rate


def test_controller_returns_profile_rate_when_schedule_allows_generation() -> None:
    schedule = AvailabilitySchedule(available=True)
    profile = RecordingProfile(rate=12.5)
    controller = TrafficController(schedule, profile)
    simulation_time = datetime(2026, 1, 1, 12, 0)

    assert controller.rate_at(simulation_time) == 12.5
    assert schedule.received_time == simulation_time
    assert profile.received_time == simulation_time


def test_controller_returns_zero_when_schedule_disallows_generation() -> None:
    schedule = AvailabilitySchedule(available=False)
    profile = RecordingProfile(rate=12.5)
    controller = TrafficController(schedule, profile)

    assert controller.rate_at(datetime(2026, 1, 1, 12, 0)) == 0.0
    assert profile.received_time is None


def test_constant_traffic_profile_rejects_negative_rate() -> None:
    with pytest.raises(ValueError, match="non-negative"):
        ConstantTrafficProfile(-1)


def test_controller_rejects_a_negative_rate_from_profile() -> None:
    class NegativeProfile:
        def rate_at(self, simulation_time: datetime) -> float:
            return -1.0

    controller = TrafficController(AvailabilitySchedule(True), NegativeProfile())

    with pytest.raises(ValueError, match="must return a non-negative"):
        controller.rate_at(datetime(2026, 1, 1, 12, 0))
