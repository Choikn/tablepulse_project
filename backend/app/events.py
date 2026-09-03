"""Backend event publishing boundary; no Kinesis or outbox in Phase D4."""

from __future__ import annotations

import os
from collections.abc import Mapping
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


class KinesisClient(Protocol):
    """Narrow boto3 client surface used by ``KinesisEventPublisher``."""

    def put_record(
        self, *, StreamName: str, Data: bytes, PartitionKey: str
    ) -> object: ...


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


class KinesisEventPublisher:
    """Publish Data Platform ingress records to one Kinesis stream.

    The canonical EventEnvelope remains unchanged in the transactional outbox.
    This publisher builds a transport record only when the Outbox Worker is
    about to publish it, which gives Kinesis and every downstream consumer the
    same ``ingested_at`` value for that delivery attempt.
    """

    def __init__(
        self,
        client: KinesisClient,
        stream_name: str,
        serializer: JsonSerializer | None = None,
    ) -> None:
        if not stream_name.strip():
            raise ValueError("stream_name must not be blank")
        self._client = client
        self._stream_name = stream_name
        self._serializer = serializer or JsonSerializer()

    def publish(
        self,
        events: tuple[EventEnvelope, ...],
        *,
        ingested_at: datetime | None = None,
    ) -> None:
        if ingested_at is None:
            raise ValueError("ingested_at is required for Kinesis publishing")
        for event in events:
            self._client.put_record(
                StreamName=self._stream_name,
                Data=self._serializer.serialize_document(
                    ingestion_document(event, ingested_at)
                ),
                PartitionKey=kinesis_partition_key(event),
            )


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


def kinesis_partition_key(event: EventEnvelope) -> str:
    """Return a stable transport key without changing business ordering rules.

    Kinesis ordering is only a transport optimization.  Downstream correctness
    remains based on ``inventory_sequence`` and ``purchase_order_sequence``.
    """
    data = event.data
    if event.event_type in {"inventory_consumed", "inventory_received"}:
        return (
            "inventory:"
            + _data_identifier(data, "store_id")
            + ":"
            + _data_identifier(data, "ingredient_id")
        )
    if event.event_type == "purchase_order_created":
        return "purchase_order:" + _data_identifier(data, "purchase_order_id")
    if event.event_type == "order_created":
        return "store:" + _data_identifier(data, "store_id")
    raise ValueError(
        f"unsupported event type for Kinesis partition key: {event.event_type}"
    )


def _data_identifier(data: Mapping[str, object], field_name: str) -> str:
    value = data.get(field_name)
    if not isinstance(value, str) or not value:
        raise ValueError(f"event data {field_name} must be a non-empty string")
    return value


def _utc_timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
