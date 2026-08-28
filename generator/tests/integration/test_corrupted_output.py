import json
import random
from datetime import datetime
from io import BytesIO
from zoneinfo import ZoneInfo

import pytest
from fastavro import schemaless_reader

from app.core.event import EventEnvelope
from app.corruption.pipeline import CorruptionPipeline
from app.main import EventDispatcher
from app.schemas.local import LocalSchemaProvider
from app.serializers.avro import AvroSerializer
from app.serializers.json import JsonSerializer

SEOUL = ZoneInfo("Asia/Seoul")


class RecordingWriter:
    def __init__(self) -> None:
        self.payloads: list[bytes] = []

    def write(self, payload: bytes) -> None:
        self.payloads.append(payload)

    def close(self) -> None:
        pass


def _event() -> EventEnvelope:
    return EventEnvelope(
        "1.0",
        "event-001",
        "order_created",
        "restaurant",
        datetime(2026, 1, 1, 12, tzinfo=SEOUL),
        "run-001",
        {
            "order_id": "ORDER-001",
            "store_id": "STORE-001",
            "menu_id": "MENU-001",
            "quantity": 1,
            "unit_price": 9000,
            "total_price": 9000,
        },
    )


def _dispatcher(corruption_type: str, writer: RecordingWriter) -> EventDispatcher:
    return EventDispatcher(
        JsonSerializer().serialize,
        CorruptionPipeline("json", 1, (corruption_type,), random.Random(42)),
        (writer,),
        None,
    )


def test_valid_json_is_written_without_corruption() -> None:
    writer = RecordingWriter()
    dispatcher = EventDispatcher(
        JsonSerializer().serialize,
        CorruptionPipeline("json", 0, (), random.Random(42)),
        (writer,),
        None,
    )

    dispatcher.dispatch(_event())

    assert json.loads(writer.payloads[0])["event_id"] == "event-001"


def test_corrupted_json_reaches_writer_for_downstream_rejection() -> None:
    writer = RecordingWriter()
    _dispatcher("wrong_type", writer).dispatch(_event())

    assert json.loads(writer.payloads[0])["data"]["quantity"] == "wrong-type"


def test_malformed_json_reaches_writer() -> None:
    writer = RecordingWriter()
    _dispatcher("malformed_serialization", writer).dispatch(_event())

    assert writer.payloads == [b""]


def test_duplicate_reaches_writer_as_identical_bytes_twice() -> None:
    writer = RecordingWriter()
    _dispatcher("duplicate", writer).dispatch(_event())

    assert len(writer.payloads) == 2
    assert writer.payloads[0] == writer.payloads[1]


def test_malformed_avro_reaches_writer_and_fails_downstream_decode() -> None:
    writer = RecordingWriter()
    provider = LocalSchemaProvider()
    dispatcher = EventDispatcher(
        AvroSerializer(provider).serialize,
        CorruptionPipeline("avro", 1, ("malformed_serialization",), random.Random(42)),
        (writer,),
        None,
    )

    event = _event()
    dispatcher.dispatch(event)

    with pytest.raises(EOFError):
        schemaless_reader(BytesIO(writer.payloads[0]), provider.get(event.event_type))
