"""Common EventEnvelope shared by Restaurant event producers."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

HISTORICAL_GENERATOR_SOURCE = "historical-generator"
BACKEND_SOURCE = "backend"
EVENT_SOURCES = frozenset({HISTORICAL_GENERATOR_SOURCE, BACKEND_SOURCE})


@dataclass(frozen=True, slots=True)
class EventEnvelope:
    """Common metadata shared by domain business events."""

    schema_version: str
    event_id: str
    event_type: str
    domain: str
    source: str
    occurred_at: datetime
    run_id: str
    data: Mapping[str, object]

    def __post_init__(self) -> None:
        if self.occurred_at.tzinfo is None or self.occurred_at.utcoffset() is None:
            msg = "occurred_at must include timezone information"
            raise ValueError(msg)
