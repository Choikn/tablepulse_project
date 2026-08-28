"""JSON serialization for contract-valid EventEnvelope values."""

from __future__ import annotations

import json

from restaurant_contract.event import EventEnvelope
from restaurant_contract.validator import RestaurantEventContract, restaurant_contract


class JsonSerializer:
    """Serialize an event envelope to one UTF-8 JSON payload."""

    def __init__(self, contract: RestaurantEventContract | None = None) -> None:
        self._contract = contract or restaurant_contract()

    def serialize(self, event: EventEnvelope) -> bytes:
        return json.dumps(
            self._contract.normalize(event), ensure_ascii=False, separators=(",", ":")
        ).encode()
