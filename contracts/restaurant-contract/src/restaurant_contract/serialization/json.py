"""JSON serialization for contract-valid EventEnvelope values."""

from __future__ import annotations

import json
from collections.abc import Mapping

from restaurant_contract.event import EventEnvelope
from restaurant_contract.validator import RestaurantEventContract, restaurant_contract


class JsonSerializer:
    """Serialize an event envelope to one UTF-8 JSON payload."""

    def __init__(self, contract: RestaurantEventContract | None = None) -> None:
        self._contract = contract or restaurant_contract()

    def serialize(self, event: EventEnvelope) -> bytes:
        return self.serialize_document(self._contract.normalize(event))

    def serialize_document(self, document: Mapping[str, object]) -> bytes:
        """Serialize a transport document derived from a canonical EventEnvelope.

        Callers may attach transport-owned metadata such as ``ingested_at`` without
        changing the producer-owned EventEnvelope contract.
        """
        return json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode()
