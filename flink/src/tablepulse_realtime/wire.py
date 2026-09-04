"""Kinesis로 들어오는 JSON wire 레코드를 파싱하고 검증한다.

실시간 job은 ``restaurant_contract.RestaurantEventContract.normalize()`` 가 만든
*이미 정규화된* JSON 문서에, Outbox Worker(realtime) 또는 S3 uploader(historical)가
붙인 transport 키 ``ingested_at`` 이 더해진 형태를 읽는다. 계약 패키지에는
*직렬화기* 만 있으므로 이 모듈이 읽기(reader) 쪽이다. 필드 집합/종류 기대값은
``restaurant_contract`` 에서 가져와 한 곳에서만 정의되도록 한다.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum

from restaurant_contract import (
    EVENT_SOURCES,
    SCHEMA_VERSION,
    expected_wire_fields,
    known_event_types,
    wire_field_kinds,
)

_ENVELOPE_FIELDS = (
    "schema_version",
    "event_id",
    "event_type",
    "domain",
    "source",
    "occurred_at",
    "run_id",
    "data",
)

_ITEM_FIELDS = frozenset({"menu_id", "quantity", "unit_price"})


class RejectReason(StrEnum):
    """레코드가 :class:`WireEvent` 가 되지 못한 이유."""

    PARSE = "parse"
    CONTRACT = "contract"


class ContractError(ValueError):
    """문서가 계약을 위반할 때 :func:`parse_document` 가 발생시킨다."""


@dataclass(frozen=True, slots=True)
class WireEvent:
    """projection 오퍼레이터로 넘어갈 준비가 된, 계약 검증을 통과한 비즈니스 이벤트."""

    event_id: str
    event_type: str
    domain: str
    source: str
    schema_version: str
    occurred_at: datetime
    run_id: str
    data: Mapping[str, object]
    ingested_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class WireReject:
    """파싱 또는 계약 검증에 실패한 레코드."""

    reason: RejectReason
    message: str
    raw: bytes


def parse_record(raw: bytes | str) -> WireEvent | WireReject:
    """Kinesis 레코드 하나를 :class:`WireEvent` 또는 :class:`WireReject` 로 변환한다.

    예외를 던지지 않는다. 잘못된 입력은 reject로 반환하여 호출자가
    reconciliation reject 카운터로 보낼 수 있게 한다.
    """
    payload = raw.encode() if isinstance(raw, str) else raw
    try:
        document = json.loads(payload)
    except (ValueError, TypeError) as exc:
        return WireReject(RejectReason.PARSE, f"invalid JSON: {exc}", payload)
    if not isinstance(document, Mapping):
        return WireReject(
            RejectReason.PARSE, "record is not a JSON object", payload
        )
    try:
        return parse_document(document)
    except ContractError as exc:
        return WireReject(RejectReason.CONTRACT, str(exc), payload)


def parse_document(document: Mapping[str, object]) -> WireEvent:
    """디코드된 wire 문서를 검증하고 :class:`WireEvent` 를 반환한다.

    envelope 또는 ``data`` 위반 시 :class:`ContractError` 를 발생시킨다.
    """
    missing = [name for name in _ENVELOPE_FIELDS if name not in document]
    if missing:
        raise ContractError(f"missing envelope fields: {missing}")

    schema_version = document["schema_version"]
    if schema_version != SCHEMA_VERSION:
        raise ContractError(f"unsupported schema_version: {schema_version!r}")

    domain = document["domain"]
    if domain != "restaurant":
        raise ContractError(f"unsupported domain: {domain!r}")

    source = document["source"]
    if source not in EVENT_SOURCES:
        raise ContractError(f"unsupported source: {source!r}")

    event_type = document["event_type"]
    if event_type not in known_event_types():
        raise ContractError(f"unsupported event_type: {event_type!r}")

    event_id = _non_empty_string(document["event_id"], "event_id")
    run_id = _non_empty_string(document["run_id"], "run_id")
    occurred_at = _aware_datetime(document["occurred_at"], "occurred_at")

    ingested_at: datetime | None = None
    raw_ingested_at = document.get("ingested_at")
    if raw_ingested_at is not None:
        ingested_at = _aware_datetime(raw_ingested_at, "ingested_at")

    raw_data = document["data"]
    if not isinstance(raw_data, Mapping):
        raise ContractError("data must be an object")
    data = _parse_data(event_type, raw_data)

    return WireEvent(
        event_id=event_id,
        event_type=event_type,
        domain=domain,
        source=source,
        schema_version=schema_version,
        occurred_at=occurred_at,
        run_id=run_id,
        data=data,
        ingested_at=ingested_at,
    )


def _parse_data(
    event_type: str, data: Mapping[str, object]
) -> dict[str, object]:
    expected = expected_wire_fields(event_type)
    actual = set(data)
    if actual != expected:
        raise ContractError(
            f"{event_type} data fields mismatch: "
            f"missing={sorted(expected - actual)}, "
            f"unexpected={sorted(actual - expected)}"
        )
    kinds = wire_field_kinds(event_type)
    parsed: dict[str, object] = {}
    for field_name, kind in kinds.items():
        value = data[field_name]
        if kind == "string":
            parsed[field_name] = _non_empty_string(value, field_name)
        elif kind == "integer":
            parsed[field_name] = _positive_int(value, field_name)
        elif kind == "decimal":
            parsed[field_name] = _decimal(value, field_name)
        elif kind == "timestamp":
            parsed[field_name] = _aware_datetime(value, field_name)
        elif kind == "items":
            parsed[field_name] = _order_items(value)
    return parsed


def _order_items(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list) or not value:
        raise ContractError("items must be a non-empty list")
    seen: set[str] = set()
    items: list[dict[str, object]] = []
    for entry in value:
        if not isinstance(entry, Mapping) or set(entry) != _ITEM_FIELDS:
            raise ContractError(
                "each item must contain menu_id, quantity, unit_price"
            )
        menu_id = _non_empty_string(entry["menu_id"], "items.menu_id")
        if menu_id in seen:
            raise ContractError(f"duplicate menu_id in items: {menu_id!r}")
        seen.add(menu_id)
        items.append(
            {
                "menu_id": menu_id,
                "quantity": _positive_int(entry["quantity"], "items.quantity"),
                "unit_price": _positive_int(
                    entry["unit_price"], "items.unit_price"
                ),
            }
        )
    return items


def _non_empty_string(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ContractError(f"{field_name} must be a non-empty string")
    return value


def _positive_int(value: object, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ContractError(f"{field_name} must be a positive integer")
    return value


def _decimal(value: object, field_name: str) -> Decimal:
    if not isinstance(value, str) or not value:
        raise ContractError(f"{field_name} must be a decimal string")
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise ContractError(f"{field_name} is not a valid decimal: {value!r}") from exc
    if not parsed.is_finite():
        raise ContractError(f"{field_name} must be a finite decimal: {value!r}")
    return parsed


def _aware_datetime(value: object, field_name: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise ContractError(f"{field_name} must be an ISO-8601 timestamp string")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ContractError(
            f"{field_name} is not an ISO-8601 timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ContractError(f"{field_name} must include a timezone offset")
    return parsed
