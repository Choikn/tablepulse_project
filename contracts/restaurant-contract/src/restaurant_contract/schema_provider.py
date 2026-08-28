"""Local Avro schema lookup for Restaurant Event Contract v1."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

from fastavro import parse_schema


class LocalSchemaProvider:
    """Load and cache one standalone Avro schema per restaurant event type."""

    def __init__(self, schema_root: Path | None = None) -> None:
        self._schema_root = schema_root or Path(__file__).with_name("schemas")
        self._cache: dict[str, Mapping[str, object]] = {}

    def get(self, event_type: str) -> Mapping[str, object]:
        if event_type not in self._cache:
            self._cache[event_type] = self._load(event_type)
        return self._cache[event_type]

    def _load(self, event_type: str) -> Mapping[str, object]:
        path = self._schema_root / "restaurant" / f"{event_type}.avsc"
        try:
            raw_schema = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError as error:
            msg = f"unsupported restaurant event_type schema: {event_type}"
            raise ValueError(msg) from error
        except json.JSONDecodeError as error:
            msg = f"invalid Avro schema file: {path}"
            raise ValueError(msg) from error
        return parse_schema(raw_schema)
