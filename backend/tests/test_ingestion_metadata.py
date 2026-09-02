from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from backend.app.events import FileEventPublisher, ingestion_document
from restaurant_contract.event import EventEnvelope


def test_ingestion_document_adds_utc_metadata_without_mutating_event() -> None:
    event = _event()

    document = ingestion_document(event, datetime(2026, 9, 2, 5, 1, 14, 123000, UTC))

    assert document["event_id"] == event.event_id
    assert document["source"] == "backend"
    assert document["occurred_at"] == event.occurred_at.isoformat()
    assert document["data"] == dict(event.data)
    assert document["ingested_at"] == "2026-09-02T05:01:14.123000Z"
    assert not hasattr(event, "ingested_at")


def test_file_publisher_emits_ingestion_record_only_when_worker_supplies_time(
    tmp_path,
) -> None:
    path = tmp_path / "events.jsonl"
    publisher = FileEventPublisher(path)

    publisher.publish((_event(),))
    publisher.publish(
        (_event(),), ingested_at=datetime(2026, 9, 2, 5, 1, 14, tzinfo=UTC)
    )

    canonical, transport = [json.loads(line) for line in path.read_text().splitlines()]
    assert "ingested_at" not in canonical
    assert transport["ingested_at"] == "2026-09-02T05:01:14Z"
    assert transport["event_id"] == canonical["event_id"]
    assert transport["source"] == canonical["source"] == "backend"
    assert transport["data"] == canonical["data"]


def test_ingestion_document_rejects_naive_timestamp() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        ingestion_document(_event(), datetime(2026, 9, 2, 5, 1, 14))


def _event() -> EventEnvelope:
    return EventEnvelope(
        "1.0",
        "evt-001",
        "order_created",
        "restaurant",
        "backend",
        datetime(2026, 9, 2, 14, 1, 12, tzinfo=UTC),
        "backend-run-001",
        {
            "order_id": "order-001",
            "store_id": "store-001",
            "items": [{"menu_id": "menu-001", "quantity": 1, "unit_price": 9000}],
            "total_amount": 9000,
        },
    )
