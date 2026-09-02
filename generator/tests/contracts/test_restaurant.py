from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from app.contracts.restaurant import restaurant_contract
from app.core.event import EventEnvelope

SEOUL = ZoneInfo("Asia/Seoul")


def _event() -> EventEnvelope:
    return EventEnvelope(
        "1.0",
        "event-001",
        "inventory_consumed",
        "restaurant",
        "historical-generator",
        datetime(2026, 1, 1, 12, tzinfo=SEOUL),
        "run-001",
        {
            "store_id": "STORE-001",
            "order_id": "ORDER-001",
            "ingredient_id": "ING-001",
            "consumed_quantity": Decimal("1.5"),
            "unit": "g",
            "remaining_quantity": Decimal("12.50"),
            "inventory_sequence": 1,
        },
    )


def test_restaurant_contract_normalizes_decimal_and_timestamp_wire_values() -> None:
    document = restaurant_contract().normalize(_event())

    assert document["source"] == "historical-generator"
    assert document["occurred_at"] == "2026-01-01T12:00:00+09:00"
    assert document["data"] == {
        "store_id": "STORE-001",
        "order_id": "ORDER-001",
        "ingredient_id": "ING-001",
        "unit": "g",
        "consumed_quantity": "1.5",
        "remaining_quantity": "12.50",
        "inventory_sequence": 1,
    }


def test_restaurant_contract_rejects_missing_or_wrong_payload_values() -> None:
    data = dict(_event().data)
    data.pop("unit")
    missing = EventEnvelope(
        "1.0",
        "event-001",
        "inventory_consumed",
        "restaurant",
        "historical-generator",
        _event().occurred_at,
        "run-001",
        data,
    )
    with pytest.raises(ValueError, match="fields mismatch"):
        restaurant_contract().normalize(missing)

    data = dict(_event().data)
    data["consumed_quantity"] = "1.5"
    wrong_type = EventEnvelope(
        "1.0",
        "event-001",
        "inventory_consumed",
        "restaurant",
        "historical-generator",
        _event().occurred_at,
        "run-001",
        data,
    )
    with pytest.raises(ValueError, match="must be a Decimal"):
        restaurant_contract().normalize(wrong_type)


def test_restaurant_contract_rejects_event_type_schema_mismatch() -> None:
    with pytest.raises(ValueError, match="event_type/schema mismatch"):
        restaurant_contract().normalize(_event(), "inventory_received")


def test_restaurant_contract_rejects_unknown_source() -> None:
    event = EventEnvelope(
        "1.0",
        "event-001",
        "inventory_consumed",
        "restaurant",
        "kinesis",
        _event().occurred_at,
        "run-001",
        _event().data,
    )

    with pytest.raises(ValueError, match="source to be one of"):
        restaurant_contract().normalize(event)
