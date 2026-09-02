import json
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from app.core.event import EventEnvelope
from app.serializers.json import JsonSerializer


def test_json_serializer_returns_utf8_payload_with_datetime_and_decimal() -> None:
    event = EventEnvelope(
        "1.0",
        "event-001",
        "inventory_consumed",
        "restaurant",
        "historical-generator",
        datetime(2026, 1, 1, 12, tzinfo=ZoneInfo("Asia/Seoul")),
        "run-001",
        {
            "store_id": "STORE-001",
            "order_id": "ORDER-001",
            "ingredient_id": "ING-001",
            "consumed_quantity": Decimal("1.50"),
            "unit": "g",
            "remaining_quantity": Decimal("12.50"),
            "inventory_sequence": 1,
        },
    )

    payload = JsonSerializer().serialize(event)

    assert isinstance(payload, bytes)
    document = json.loads(payload)
    assert document["source"] == "historical-generator"
    assert document["occurred_at"] == "2026-01-01T12:00:00+09:00"
    assert document["data"]["remaining_quantity"] == "12.50"
