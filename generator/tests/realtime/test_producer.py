import random
from datetime import datetime
from zoneinfo import ZoneInfo

from app.domains.restaurant.profile import MenuDemandProfile
from app.realtime.backend_client import AvailableMenu
from app.realtime.producer import RestaurantRealtimeProducer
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


class RecordingBackend:
    def __init__(self) -> None:
        self.availability_requests: list[str] = []
        self.orders: list[tuple[str, str, int, str]] = []

    def available_menus(self, store_id: str) -> tuple[AvailableMenu, ...]:
        self.availability_requests.append(store_id)
        return (
            AvailableMenu("MENU-001", 9000),
            AvailableMenu("MENU-004", 11000),
        )

    def create_order(
        self, store_id: str, menu_id: str, quantity: int, idempotency_key: str
    ) -> None:
        self.orders.append((store_id, menu_id, quantity, idempotency_key))


def test_realtime_producer_queries_backend_and_submits_only_an_order(
    monkeypatch,
) -> None:
    now = datetime(2026, 7, 1, 12, tzinfo=ZoneInfo("Asia/Seoul"))
    backend = RecordingBackend()
    monkeypatch.setattr("app.realtime.producer.poisson_sample", lambda *_: 1)
    producer = RestaurantRealtimeProducer(
        FixedClock(now),
        {
            "STORE-001": TrafficController(
                AlwaysOpenSchedule(), ConstantTrafficProfile(1)
            )
        },
        MenuDemandProfile({"STORE-001": {"MENU-001": 0.0, "MENU-004": 1.0}}),
        backend,
        random.Random(42),
        "run-001",
        1.0,
    )

    producer.run_once(now)

    assert backend.availability_requests == ["STORE-001"]
    assert len(backend.orders) == 1
    store_id, menu_id, quantity, idempotency_key = backend.orders[0]
    assert (store_id, menu_id) == ("STORE-001", "MENU-004")
    assert quantity in (1, 2, 3)
    assert idempotency_key.startswith("run-001:")
    assert not hasattr(producer, "_inventory")
    assert not hasattr(producer, "_sales_processor")
    assert not hasattr(producer, "_procurement_processor")


def test_realtime_producer_does_not_order_when_backend_has_no_available_menu(
    monkeypatch,
) -> None:
    class EmptyBackend(RecordingBackend):
        def available_menus(self, store_id: str) -> tuple[AvailableMenu, ...]:
            self.availability_requests.append(store_id)
            return ()

    now = datetime(2026, 7, 1, 12, tzinfo=ZoneInfo("Asia/Seoul"))
    backend = EmptyBackend()
    monkeypatch.setattr("app.realtime.producer.poisson_sample", lambda *_: 1)
    producer = RestaurantRealtimeProducer(
        FixedClock(now),
        {
            "STORE-001": TrafficController(
                AlwaysOpenSchedule(), ConstantTrafficProfile(1)
            )
        },
        MenuDemandProfile({"STORE-001": {"MENU-001": 1.0}}),
        backend,
        random.Random(42),
        "run-001",
        1.0,
    )

    producer.run_once(now)

    assert backend.availability_requests == ["STORE-001"]
    assert backend.orders == []
