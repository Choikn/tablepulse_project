import random
from datetime import datetime
from zoneinfo import ZoneInfo

from app.core.event import EventEnvelope
from app.domains.restaurant.realtime import RestaurantRealtimeLoop
from app.traffic.controller import TrafficController
from app.traffic.profile import ConstantTrafficProfile


class AlwaysOpenSchedule:
    def can_generate_at(self, simulation_time: datetime) -> bool:
        return True


class FixedClock:
    def __init__(self, now: datetime) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now


class RecordingProcurementProcessor:
    def __init__(self, receipt: EventEnvelope, reorder: EventEnvelope) -> None:
        self._receipt = receipt
        self._reorder = reorder

    def receive_due(self, simulation_time: datetime) -> tuple[EventEnvelope, ...]:
        return (self._receipt,)

    def evaluate_reorders(
        self, simulation_time: datetime, run_id: str
    ) -> tuple[EventEnvelope, ...]:
        return (self._reorder,)


class RecordingOrderGenerator:
    def __init__(self, event: EventEnvelope) -> None:
        self._event = event

    def generate(self, store_id: str, occurred_at: datetime) -> EventEnvelope:
        return self._event


class RecordingSalesProcessor:
    def __init__(self, event: EventEnvelope) -> None:
        self._event = event

    def process(self, order_event: EventEnvelope) -> tuple[EventEnvelope, ...]:
        return (self._event,)


def _event(event_type: str) -> EventEnvelope:
    return EventEnvelope(
        "1.0",
        event_type,
        event_type,
        "restaurant",
        datetime(2026, 1, 1, 12, tzinfo=ZoneInfo("Asia/Seoul")),
        "run-001",
        {"store_id": "STORE-001"},
    )


def test_realtime_bucket_preserves_business_event_order(monkeypatch) -> None:
    received = _event("inventory_received")
    order = _event("order_created")
    consumed = _event("inventory_consumed")
    reordered = _event("purchase_order_created")
    emitted: list[EventEnvelope] = []
    monkeypatch.setattr("app.domains.restaurant.realtime._poisson_sample", lambda *_: 1)
    loop = RestaurantRealtimeLoop(
        FixedClock(order.occurred_at),
        {
            "STORE-001": TrafficController(
                AlwaysOpenSchedule(), ConstantTrafficProfile(1)
            )
        },
        RecordingOrderGenerator(order),
        RecordingSalesProcessor(consumed),
        RecordingProcurementProcessor(received, reordered),
        random.Random(42),
        "run-001",
        emitted.append,
        1.0,
    )

    loop.run_once(order.occurred_at)

    assert [event.event_type for event in emitted] == [
        "inventory_received",
        "order_created",
        "inventory_consumed",
        "purchase_order_created",
    ]
