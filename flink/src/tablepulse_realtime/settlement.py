"""전용 settlement 스트림으로 전달되는 settlement 컨트롤 메시지.

Batch / Targeted Settlement이 cutoff(``settled_sequence`` — window timestamp가
아니라 비즈니스 시퀀스) 시점의 authoritative ``settled_quantity`` 와 monotonic
``settlement_version`` 을 계산한다. 실시간 job은 이걸 소비해 inventory projection을
re-base한다: ``current = settled base + cutoff 이후 live delta``. 이미 적용된
version보다 새롭지 않은 메시지는 무시한다.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation

from tablepulse_realtime.wire import RejectReason, WireReject

MESSAGE_TYPE = "inventory_settlement"

_REQUIRED = (
    "store_id",
    "ingredient_id",
    "settled_sequence",
    "settled_quantity",
    "settlement_version",
    "settled_at",
)


@dataclass(frozen=True, slots=True)
class SettlementMessage:
    store_id: str
    ingredient_id: str
    settled_sequence: int
    settled_quantity: Decimal
    settlement_version: int
    settled_at: datetime
    reconciliation_run_id: str | None = None


def parse_settlement_record(raw: bytes | str) -> SettlementMessage | WireReject:
    payload = raw.encode() if isinstance(raw, str) else raw
    try:
        document = json.loads(payload)
    except (ValueError, TypeError) as exc:
        return WireReject(RejectReason.PARSE, f"invalid JSON: {exc}", payload)
    if not isinstance(document, Mapping):
        return WireReject(RejectReason.PARSE, "record is not a JSON object", payload)
    try:
        return parse_settlement(document)
    except ValueError as exc:
        return WireReject(RejectReason.CONTRACT, str(exc), payload)


def parse_settlement(document: Mapping[str, object]) -> SettlementMessage:
    message_type = document.get("message_type", MESSAGE_TYPE)
    if message_type != MESSAGE_TYPE:
        raise ValueError(f"unsupported settlement message_type: {message_type!r}")

    missing = [name for name in _REQUIRED if name not in document]
    if missing:
        raise ValueError(f"missing settlement fields: {missing}")

    run_id = document.get("reconciliation_run_id")
    if run_id is not None and (not isinstance(run_id, str) or not run_id):
        raise ValueError(
            "reconciliation_run_id must be a non-empty string when present"
        )

    return SettlementMessage(
        store_id=_non_empty_string(document["store_id"], "store_id"),
        ingredient_id=_non_empty_string(document["ingredient_id"], "ingredient_id"),
        settled_sequence=_positive_int(
            document["settled_sequence"], "settled_sequence"
        ),
        settled_quantity=_decimal(document["settled_quantity"], "settled_quantity"),
        settlement_version=_positive_int(
            document["settlement_version"], "settlement_version"
        ),
        settled_at=_aware_datetime(document["settled_at"], "settled_at"),
        reconciliation_run_id=run_id,
    )


def _non_empty_string(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def _positive_int(value: object, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"{field_name} must be a positive integer")
    return value


def _decimal(value: object, field_name: str) -> Decimal:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field_name} must be a decimal string")
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError(f"{field_name} is not a valid decimal: {value!r}") from exc
    if not parsed.is_finite():
        raise ValueError(f"{field_name} must be finite")
    return parsed


def _aware_datetime(value: object, field_name: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field_name} must be an ISO-8601 timestamp string")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"{field_name} is not ISO-8601: {value!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field_name} must include a timezone offset")
    return parsed
