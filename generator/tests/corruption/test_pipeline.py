import json
import logging
import random
from datetime import datetime
from decimal import Decimal
from io import BytesIO
from zoneinfo import ZoneInfo

import pytest
from fastavro import schemaless_reader

from app.contracts.restaurant import restaurant_contract
from app.core.event import EventEnvelope
from app.core.randomness import derived_random
from app.corruption.pipeline import CorruptionPipeline
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.schemas.local import LocalSchemaProvider
from app.serializers.avro import AvroSerializer
from app.serializers.json import JsonSerializer

SEOUL = ZoneInfo("Asia/Seoul")


def _order_event() -> EventEnvelope:
    return EventEnvelope(
        "1.0",
        "event-order-001",
        "order_created",
        "restaurant",
        "historical-generator",
        datetime(2026, 1, 1, 12, tzinfo=SEOUL),
        "run-001",
        {
            "order_id": "ORDER-001",
            "store_id": "STORE-001",
            "items": [{"menu_id": "MENU-001", "quantity": 2, "unit_price": 9000}],
            "total_amount": 18000,
        },
    )


def _consumed_event() -> EventEnvelope:
    return EventEnvelope(
        "1.0",
        "event-consumed-001",
        "inventory_consumed",
        "restaurant",
        "historical-generator",
        datetime(2026, 1, 1, 12, tzinfo=SEOUL),
        "run-001",
        {
            "store_id": "STORE-001",
            "order_id": "ORDER-001",
            "ingredient_id": "ING-001",
            "consumed_quantity": Decimal("150"),
            "unit": "g",
            "remaining_quantity": Decimal("9850"),
            "inventory_sequence": 1,
        },
    )


def _json_pipeline(corruption_type: str) -> CorruptionPipeline:
    return CorruptionPipeline("json", 1, (corruption_type,), random.Random(42))


def test_disabled_corruption_returns_baseline_without_consuming_rng() -> None:
    event = _order_event()
    payload = JsonSerializer().serialize(event)
    rng = random.Random(42)
    pipeline = CorruptionPipeline("json", 0, (), rng)
    expected_next_value = random.Random(42).random()

    assert pipeline.apply(event, payload) == (payload,)
    assert rng.random() == expected_next_value


@pytest.mark.parametrize("corruption_type", ["missing_field", "wrong_type"])
def test_schema_invalid_json_is_written_as_raw_corrupted_payload(
    corruption_type: str,
) -> None:
    payload = _json_pipeline(corruption_type).apply(
        _order_event(), JsonSerializer().serialize(_order_event())
    )[0]
    document = json.loads(payload)

    if corruption_type == "missing_field":
        assert "items" not in document["data"]
    else:
        assert document["data"]["total_amount"] == "wrong-type"

    with pytest.raises(ValueError):
        restaurant_contract().normalize(
            EventEnvelope(
                "1.0",
                "event-invalid",
                "order_created",
                "restaurant",
                "historical-generator",
                _order_event().occurred_at,
                "run-001",
                document["data"],
            )
        )


@pytest.mark.parametrize(
    ("corruption_type", "field_name", "invalid_id"),
    [
        ("invalid_menu_id", "menu_id", "MENU-UNKNOWN"),
        ("invalid_ingredient_id", "ingredient_id", "ING-UNKNOWN"),
    ],
)
def test_referential_invalid_json_remains_contract_valid(
    corruption_type: str, field_name: str, invalid_id: str
) -> None:
    event = _order_event() if field_name == "menu_id" else _consumed_event()
    payload = _json_pipeline(corruption_type).apply(
        event, JsonSerializer().serialize(event)
    )[0]
    document = json.loads(payload)
    if field_name == "menu_id":
        invalid_reference_id = document["data"]["items"][0][field_name]
    else:
        invalid_reference_id = document["data"][field_name]

    assert invalid_reference_id == invalid_id
    master_data = load_restaurant_master_data()
    known_ids = (
        {menu.menu_id for menu in master_data.menus}
        if field_name == "menu_id"
        else {ingredient.ingredient_id for ingredient in master_data.ingredients}
    )
    assert invalid_reference_id not in known_ids
    referential_invalid_event = EventEnvelope(
        "1.0",
        event.event_id,
        event.event_type,
        event.domain,
        event.source,
        event.occurred_at,
        event.run_id,
        (
            {
                **event.data,
                "items": [{**event.data["items"][0], field_name: invalid_reference_id}],
            }
            if field_name == "menu_id"
            else {**event.data, field_name: invalid_reference_id}
        ),
    )
    normalized = restaurant_contract().normalize(referential_invalid_event)["data"]
    if field_name == "menu_id":
        assert normalized["items"][0][field_name] == invalid_id
    else:
        assert normalized[field_name] == invalid_id


@pytest.mark.parametrize("corruption_type", ["negative_quantity", "impossible_price"])
def test_business_invalid_json_is_not_a_referential_mutation(
    corruption_type: str,
) -> None:
    event = _order_event()
    document = json.loads(
        _json_pipeline(corruption_type).apply(event, JsonSerializer().serialize(event))[
            0
        ]
    )

    if corruption_type == "negative_quantity":
        assert document["data"]["items"][0]["quantity"] == -1
    else:
        assert document["data"]["items"][0]["unit_price"] == -1


def test_invalid_timestamp_is_valid_json_but_invalid_time_value() -> None:
    event = _order_event()
    document = json.loads(
        _json_pipeline("invalid_timestamp").apply(
            event, JsonSerializer().serialize(event)
        )[0]
    )

    assert document["occurred_at"] == "not-a-timestamp"
    with pytest.raises(ValueError):
        datetime.fromisoformat(document["occurred_at"])


@pytest.mark.parametrize("corruption_type", ["null_required", "invalid_enum"])
def test_additional_common_json_faults_are_emitted(corruption_type: str) -> None:
    event = _consumed_event()
    document = json.loads(
        _json_pipeline(corruption_type).apply(event, JsonSerializer().serialize(event))[
            0
        ]
    )

    if corruption_type == "null_required":
        assert any(value is None for value in document["data"].values())
    else:
        assert document["data"]["unit"] == "invalid-unit"


def test_invalid_enum_falls_back_to_invalid_domain_when_event_has_no_unit() -> None:
    event = _order_event()
    document = json.loads(
        _json_pipeline("invalid_enum").apply(event, JsonSerializer().serialize(event))[
            0
        ]
    )

    assert document["domain"] == "invalid-domain"


def test_duplicate_reemits_identical_serialized_bytes() -> None:
    event = _order_event()
    payload = JsonSerializer().serialize(event)

    assert _json_pipeline("duplicate").apply(event, payload) == (payload, payload)


def test_corruption_label_is_diagnostic_only(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    event = _order_event()
    pipeline = CorruptionPipeline(
        "json", 1, ("wrong_type",), random.Random(42), include_label=True
    )

    payload = pipeline.apply(event, JsonSerializer().serialize(event))[0]

    assert "_simulation" not in json.loads(payload)
    assert "corruption_type=wrong_type" in caplog.text


def test_malformed_json_is_not_parseable() -> None:
    event = _order_event()
    payload = _json_pipeline("malformed_serialization").apply(
        event, JsonSerializer().serialize(event)
    )[0]

    with pytest.raises(json.JSONDecodeError):
        json.loads(payload)


def test_malformed_avro_is_not_decodable() -> None:
    event = _consumed_event()
    provider = LocalSchemaProvider()
    payload = CorruptionPipeline(
        "avro", 1, ("malformed_serialization",), random.Random(42)
    ).apply(event, AvroSerializer(provider).serialize(event))[0]

    with pytest.raises(EOFError):
        schemaless_reader(BytesIO(payload), provider.get(event.event_type))


def test_avro_rejects_explicit_json_only_corruption_type() -> None:
    with pytest.raises(ValueError, match="not supported for avro"):
        CorruptionPipeline("avro", 1, ("wrong_type",), random.Random(42))


def test_corruption_stream_is_reproducible_from_root_seed() -> None:
    event = _order_event()
    payload = JsonSerializer().serialize(event)
    first = CorruptionPipeline(
        "json", 0.7, ("wrong_type", "duplicate"), derived_random(42, "corruption")
    )
    second = CorruptionPipeline(
        "json", 0.7, ("wrong_type", "duplicate"), derived_random(42, "corruption")
    )

    assert [first.apply(event, payload) for _ in range(10)] == [
        second.apply(event, payload) for _ in range(10)
    ]
