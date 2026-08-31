"""Post-serialization data-quality fault injection."""

from __future__ import annotations

import json
import logging
import random

from restaurant_contract.event import EventEnvelope

from app.corruption.common import (
    AVRO_TYPES,
    COMMON_JSON_TYPES,
    CorruptionType,
    corrupt_common_json,
)
from app.corruption.restaurant import corrupt_restaurant_json

_LOGGER = logging.getLogger(__name__)
_RESTAURANT_TYPES = frozenset(
    {
        CorruptionType.INVALID_MENU_ID,
        CorruptionType.INVALID_INGREDIENT_ID,
        CorruptionType.NEGATIVE_QUANTITY,
        CorruptionType.IMPOSSIBLE_PRICE,
    }
)


class CorruptionPipeline:
    """Optionally alter valid serialized payloads before writer delivery."""

    def __init__(
        self,
        serializer_name: str,
        rate: float,
        corruption_types: tuple[str, ...],
        rng: random.Random,
        include_label: bool = False,
    ) -> None:
        self._serializer_name = serializer_name
        self._rate = rate
        self._rng = rng
        self._include_label = include_label
        selected = tuple(CorruptionType(item) for item in corruption_types)
        supported = _supported_types(serializer_name)
        unsupported = set(selected) - supported
        if unsupported:
            msg = (
                f"corruption types not supported for {serializer_name}: "
                f"{sorted(item.value for item in unsupported)}"
            )
            raise ValueError(msg)
        self._selected = selected or tuple(
            sorted(supported, key=lambda item: item.value)
        )

    def apply(self, event: EventEnvelope, payload: bytes) -> tuple[bytes, ...]:
        """Return original, duplicate, or deliberately corrupted writer payloads."""
        if self._rate == 0 or self._rng.random() >= self._rate:
            return (payload,)
        candidates = tuple(
            corruption_type
            for corruption_type in self._selected
            if _applies_to(corruption_type, event)
        )
        if not candidates:
            return (payload,)
        corruption_type = self._rng.choice(candidates)
        self._log_label(event, corruption_type)
        if corruption_type is CorruptionType.DUPLICATE:
            return (payload, payload)
        if corruption_type is CorruptionType.MALFORMED_SERIALIZATION:
            return (b"",)
        if self._serializer_name != "json":
            msg = f"structured corruption is not supported for {self._serializer_name}"
            raise ValueError(msg)
        return (self._corrupt_json(payload, corruption_type),)

    def _corrupt_json(self, payload: bytes, corruption_type: CorruptionType) -> bytes:
        parsed = json.loads(payload)
        if not isinstance(parsed, dict):
            msg = "canonical JSON payload must be an object"
            raise ValueError(msg)
        document: dict[str, object] = parsed
        if corruption_type in COMMON_JSON_TYPES:
            corrupt_common_json(document, corruption_type)
        else:
            corrupt_restaurant_json(document, corruption_type)
        return json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode()

    def _log_label(self, event: EventEnvelope, corruption_type: CorruptionType) -> None:
        if self._include_label:
            _LOGGER.info(
                "fault injection event_id=%s corruption_type=%s",
                event.event_id,
                corruption_type.value,
            )


def _supported_types(serializer_name: str) -> frozenset[CorruptionType]:
    if serializer_name == "json":
        return COMMON_JSON_TYPES | _RESTAURANT_TYPES
    if serializer_name == "avro":
        return AVRO_TYPES
    msg = f"unsupported serializer for corruption: {serializer_name}"
    raise ValueError(msg)


def _applies_to(corruption_type: CorruptionType, event: EventEnvelope) -> bool:
    data = event.data
    if corruption_type is CorruptionType.INVALID_MENU_ID:
        return event.event_type == "order_created"
    if corruption_type is CorruptionType.INVALID_INGREDIENT_ID:
        return "ingredient_id" in data
    if corruption_type is CorruptionType.INVALID_ENUM:
        return True
    if corruption_type is CorruptionType.IMPOSSIBLE_PRICE:
        return event.event_type == "order_created"
    return True
