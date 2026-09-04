"""Kinesis wire 레코드 파서 테스트."""

from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal

import pytest
from conftest import read_jsonl, wire_bytes

from tablepulse_realtime.wire import (
    RejectReason,
    WireEvent,
    WireReject,
    parse_record,
)

VALID_FIXTURES = [
    "order_created.valid.jsonl",
    "inventory_consumed.valid.jsonl",
    "inventory_received.valid.jsonl",
    "purchase_order_created.valid.jsonl",
]


@pytest.mark.parametrize("fixture", VALID_FIXTURES)
def test_valid_fixture_parses(fixture: str) -> None:
    event = parse_record(wire_bytes(fixture))

    assert isinstance(event, WireEvent)
    assert event.domain == "restaurant"
    assert event.schema_version == "1.0"
    assert event.source == "backend"
    assert isinstance(event.occurred_at, datetime)
    assert event.occurred_at.utcoffset() is not None
    assert isinstance(event.ingested_at, datetime)
    assert event.ingested_at.utcoffset() is not None


def test_decimal_fields_are_decimal_not_float() -> None:
    event = parse_record(wire_bytes("inventory_consumed.valid.jsonl"))

    assert isinstance(event, WireEvent)
    assert event.data["consumed_quantity"] == Decimal("150.00")
    assert isinstance(event.data["consumed_quantity"], Decimal)
    assert isinstance(event.data["remaining_quantity"], Decimal)
    assert event.data["inventory_sequence"] == 42


def test_order_items_preserved() -> None:
    event = parse_record(wire_bytes("order_created.valid.jsonl"))

    assert isinstance(event, WireEvent)
    assert [item["menu_id"] for item in event.data["items"]] == [
        "MENU-001",
        "MENU-007",
    ]
    assert event.data["total_amount"] == 30000


def test_purchase_order_timestamp_field_parsed() -> None:
    event = parse_record(wire_bytes("purchase_order_created.valid.jsonl"))

    assert isinstance(event, WireEvent)
    assert isinstance(event.data["expected_at"], datetime)
    assert event.data["expected_at"].utcoffset() is not None


def test_missing_ingested_at_is_allowed() -> None:
    [record] = read_jsonl("order_created.valid.jsonl")
    record.pop("ingested_at")

    event = parse_record(json.dumps(record).encode())

    assert isinstance(event, WireEvent)
    assert event.ingested_at is None


@pytest.mark.parametrize(
    "case",
    read_jsonl("events.invalid.jsonl"),
    ids=lambda c: c["name"],
)
def test_invalid_records_are_rejected(case: dict) -> None:
    payload = case["payload"]
    raw = payload if isinstance(payload, str) else json.dumps(payload).encode()

    result = parse_record(raw)

    assert isinstance(result, WireReject), case["name"]
    assert result.reason == RejectReason(case["expect_reason"]), case["name"]
    assert result.raw  # reject sink용으로 원본 bytes 보존
