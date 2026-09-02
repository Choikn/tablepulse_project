import json
from datetime import datetime, timedelta
from decimal import Decimal
from io import BytesIO
from zoneinfo import ZoneInfo

import pytest
from fastavro import schemaless_reader

from app.core.event import EventEnvelope
from app.factories.serializer import create_serializer
from app.schemas.local import LocalSchemaProvider
from app.serializers.avro import AvroSerializer
from app.serializers.json import JsonSerializer

SEOUL = ZoneInfo("Asia/Seoul")
OCCURRED_AT = datetime(2026, 1, 1, 12, tzinfo=SEOUL)


def _events() -> tuple[EventEnvelope, ...]:
    return (
        EventEnvelope(
            "1.0",
            "event-order",
            "order_created",
            "restaurant",
            "historical-generator",
            OCCURRED_AT,
            "run-001",
            {
                "order_id": "ORDER-001",
                "store_id": "STORE-001",
                "items": [{"menu_id": "MENU-001", "quantity": 2, "unit_price": 9000}],
                "total_amount": 18000,
            },
        ),
        EventEnvelope(
            "1.0",
            "event-consumed",
            "inventory_consumed",
            "restaurant",
            "historical-generator",
            OCCURRED_AT,
            "run-001",
            {
                "store_id": "STORE-001",
                "order_id": "ORDER-001",
                "ingredient_id": "ING-001",
                "consumed_quantity": Decimal("150.5"),
                "unit": "g",
                "remaining_quantity": Decimal("9849.5"),
                "inventory_sequence": 1,
            },
        ),
        EventEnvelope(
            "1.0",
            "event-po",
            "purchase_order_created",
            "restaurant",
            "historical-generator",
            OCCURRED_AT,
            "run-001",
            {
                "purchase_order_id": "PO-001",
                "store_id": "STORE-001",
                "supplier_id": "SUP-001",
                "ingredient_id": "ING-001",
                "ordered_quantity": Decimal("40000"),
                "unit": "g",
                "expected_at": OCCURRED_AT + timedelta(days=2),
                "purchase_order_sequence": 1,
            },
        ),
        EventEnvelope(
            "1.0",
            "event-received",
            "inventory_received",
            "restaurant",
            "historical-generator",
            OCCURRED_AT,
            "run-001",
            {
                "purchase_order_id": "PO-001",
                "store_id": "STORE-001",
                "supplier_id": "SUP-001",
                "ingredient_id": "ING-001",
                "received_quantity": Decimal("40000"),
                "unit": "g",
                "remaining_quantity": Decimal("50000"),
                "inventory_sequence": 2,
                "purchase_order_sequence": 2,
            },
        ),
    )


@pytest.mark.parametrize("event", _events(), ids=lambda event: event.event_type)
def test_avro_round_trip_matches_json_contract_document(event: EventEnvelope) -> None:
    provider = LocalSchemaProvider()
    payload = AvroSerializer(provider).serialize(event)

    decoded = schemaless_reader(BytesIO(payload), provider.get(event.event_type))
    json_document = json.loads(JsonSerializer().serialize(event))

    assert decoded == json_document


def test_avro_serializer_rejects_schema_event_type_mismatch() -> None:
    class WrongSchemaProvider:
        def get(self, event_type: str) -> object:
            del event_type
            return LocalSchemaProvider().get("inventory_received")

    with pytest.raises(ValueError, match="event_type/schema mismatch"):
        AvroSerializer(WrongSchemaProvider()).serialize(_events()[0])  # type: ignore[arg-type]


def test_serializer_factory_selects_avro() -> None:
    assert isinstance(create_serializer("avro"), AvroSerializer)
