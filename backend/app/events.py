"""Backend event publishing boundary; no Kinesis or outbox in Phase D4."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Protocol

from restaurant_contract.event import EventEnvelope
from restaurant_contract.serialization.json import JsonSerializer


class EventPublisher(Protocol):
    def publish(self, events: tuple[EventEnvelope, ...]) -> None:
        """Deliver events after the operational state has committed."""


class InMemoryEventPublisher:
    """Test publisher retaining the exact emitted event sequence."""

    def __init__(self) -> None:
        self.events: list[EventEnvelope] = []

    def publish(self, events: tuple[EventEnvelope, ...]) -> None:
        self.events.extend(events)


class FileEventPublisher:
    """Append contract-valid JSON events as local JSONL after commit."""

    def __init__(self, path: Path, serializer: JsonSerializer | None = None) -> None:
        self._path = path
        self._serializer = serializer or JsonSerializer()

    def publish(self, events: tuple[EventEnvelope, ...]) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with self._path.open("ab") as output:
            for event in events:
                output.write(self._serializer.serialize(event))
                output.write(b"\n")
            output.flush()
            os.fsync(output.fileno())
