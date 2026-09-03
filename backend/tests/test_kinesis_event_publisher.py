from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from backend.app.events import KinesisEventPublisher, kinesis_partition_key
from restaurant_contract.event import EventEnvelope


class FakeKinesisClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []

    def put_record(self, **kwargs: object) -> object:
        self.calls.append(kwargs)
        return {"SequenceNumber": "1", "ShardId": "shardId-000000000000"}


class FailingKinesisClient:
    def put_record(self, **kwargs: object) -> object:
        del kwargs
        raise OSError("Kinesis unavailable")


def test_kinesis_publisher_serializes_transport_record_at_ingress_boundary() -> None:
    client = FakeKinesisClient()
    publisher = KinesisEventPublisher(client, "tablepulse-restaurant-events")
    event = _inventory_event()

    publisher.publish((event,), ingested_at=datetime(2026, 9, 3, 6, 0, tzinfo=UTC))

    assert len(client.calls) == 1
    call = client.calls[0]
    assert call["StreamName"] == "tablepulse-restaurant-events"
    assert call["PartitionKey"] == "inventory:STORE-001:ING-001"
    document = json.loads(call["Data"])
    assert document["event_id"] == event.event_id
    assert document["source"] == "backend"
    assert document["occurred_at"] == "2026-09-03T15:00:00+09:00"
    assert document["ingested_at"] == "2026-09-03T06:00:00Z"
    assert document["data"] == {
        "store_id": "STORE-001",
        "order_id": "ORDER-001",
        "ingredient_id": "ING-001",
        "unit": "g",
        "inventory_sequence": 10,
        "consumed_quantity": "3",
        "remaining_quantity": "21",
    }
    assert not hasattr(event, "ingested_at")


@pytest.mark.parametrize(
    ("event_factory", "expected"),
    [
        ("order", "store:STORE-001"),
        ("purchase_order", "purchase_order:PO-001"),
        ("inventory", "inventory:STORE-001:ING-001"),
    ],
)
def test_kinesis_partition_key_uses_business_stream(event_factory, expected) -> None:
    events = {
        "order": _order_event,
        "purchase_order": _purchase_order_event,
        "inventory": _inventory_event,
    }
    assert kinesis_partition_key(events[event_factory]()) == expected


def test_kinesis_publisher_requires_worker_ingestion_timestamp() -> None:
    with pytest.raises(ValueError, match="ingested_at is required"):
        KinesisEventPublisher(FakeKinesisClient(), "stream").publish((_order_event(),))


def test_kinesis_publisher_propagates_delivery_failure_to_outbox_worker() -> None:
    with pytest.raises(OSError, match="Kinesis unavailable"):
        KinesisEventPublisher(FailingKinesisClient(), "stream").publish(
            (_order_event(),), ingested_at=datetime(2026, 9, 3, 6, 0, tzinfo=UTC)
        )


def _envelope(event_type: str, data: dict[str, object]) -> EventEnvelope:
    return EventEnvelope(
        "1.0",
        f"evt-{event_type}",
        event_type,
        "restaurant",
        "backend",
        datetime(2026, 9, 3, 15, 0, tzinfo=ZoneInfo("Asia/Seoul")),
        "backend-run-001",
        data,
    )


def _order_event() -> EventEnvelope:
    return _envelope(
        "order_created",
        {
            "order_id": "ORDER-001",
            "store_id": "STORE-001",
            "items": [{"menu_id": "MENU-001", "quantity": 1, "unit_price": 9000}],
            "total_amount": 9000,
        },
    )


def _purchase_order_event() -> EventEnvelope:
    return _envelope(
        "purchase_order_created",
        {
            "purchase_order_id": "PO-001",
            "store_id": "STORE-001",
            "ingredient_id": "ING-001",
            "supplier_id": "SUP-001",
            "ordered_quantity": Decimal("10"),
            "unit": "g",
            "expected_at": datetime(2026, 9, 4, 15, 0, tzinfo=ZoneInfo("Asia/Seoul")),
            "purchase_order_sequence": 1,
        },
    )


def _inventory_event() -> EventEnvelope:
    return _envelope(
        "inventory_consumed",
        {
            "store_id": "STORE-001",
            "order_id": "ORDER-001",
            "ingredient_id": "ING-001",
            "unit": "g",
            "inventory_sequence": 10,
            "consumed_quantity": Decimal("3"),
            "remaining_quantity": Decimal("21"),
        },
    )
