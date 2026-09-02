"""Backend event publishing boundary; no Kinesis or outbox in Phase D4."""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from restaurant_contract.event import EventEnvelope
from restaurant_contract.serialization.json import JsonSerializer
from restaurant_contract.validator import restaurant_contract


class EventPublisher(Protocol):
    def publish(
        self,
        events: tuple[EventEnvelope, ...],
        *,
        ingested_at: datetime | None = None,
    ) -> None:
        """Deliver events after the operational state has committed.

        ``ingested_at`` is supplied only by the Data Platform ingress boundary.
        """


class InMemoryEventPublisher:
    """Test publisher retaining the exact emitted event sequence."""

    def __init__(self) -> None:
        self.events: list[EventEnvelope] = []

    def publish(
        self,
        events: tuple[EventEnvelope, ...],
        *,
        ingested_at: datetime | None = None,
    ) -> None:
        del ingested_at
        self.events.extend(events)


class FileEventPublisher:
    """Append contract-valid JSON events as local JSONL after commit."""

    def __init__(self, path: Path, serializer: JsonSerializer | None = None) -> None:
        self._path = path
        self._serializer = serializer or JsonSerializer()

    def publish(
        self,
        events: tuple[EventEnvelope, ...],
        *,
        ingested_at: datetime | None = None,
    ) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with self._path.open("ab") as output:
            for event in events:
                if ingested_at is None:
                    output.write(self._serializer.serialize(event))
                else:
                    output.write(
                        self._serializer.serialize_document(
                            ingestion_document(event, ingested_at)
                        )
                    )
                output.write(b"\n")
            output.flush()
            os.fsync(output.fileno())


def ingestion_document(
    event: EventEnvelope, ingested_at: datetime
) -> dict[str, object]:
    """Build the transport record at the Data Platform ingestion boundary.

    The returned mapping is intentionally not an EventEnvelope: ``ingested_at`` is
    transport metadata and must never be written back to the canonical outbox
    payload.
    """
    if ingested_at.tzinfo is None or ingested_at.utcoffset() is None:
        raise ValueError("ingested_at must be timezone-aware")
    document = restaurant_contract().normalize(event)
    document["ingested_at"] = _utc_timestamp(ingested_at)
    return document


def _utc_timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
