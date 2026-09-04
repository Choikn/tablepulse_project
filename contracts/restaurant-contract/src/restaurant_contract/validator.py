"""Restaurant Event Contract v1 validator and wire-document normalizer."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal

from restaurant_contract.event import EVENT_SOURCES, EventEnvelope

SCHEMA_VERSION = "1.0"

_STRING_FIELDS: dict[str, tuple[str, ...]] = {
    "order_created": ("order_id", "store_id"),
    "inventory_consumed": (
        "store_id",
        "order_id",
        "ingredient_id",
        "unit",
    ),
    "purchase_order_created": (
        "purchase_order_id",
        "store_id",
        "supplier_id",
        "ingredient_id",
        "unit",
    ),
    "inventory_received": (
        "purchase_order_id",
        "store_id",
        "supplier_id",
        "ingredient_id",
        "unit",
    ),
}
_INTEGER_FIELDS: dict[str, tuple[str, ...]] = {
    "order_created": ("total_amount",),
    "inventory_consumed": ("inventory_sequence",),
    "purchase_order_created": ("purchase_order_sequence",),
    "inventory_received": ("inventory_sequence", "purchase_order_sequence"),
}
_DECIMAL_FIELDS: dict[str, tuple[str, ...]] = {
    "inventory_consumed": ("consumed_quantity", "remaining_quantity"),
    "purchase_order_created": ("ordered_quantity",),
    "inventory_received": ("received_quantity", "remaining_quantity"),
}
_TIMESTAMP_FIELDS: dict[str, tuple[str, ...]] = {
    "purchase_order_created": ("expected_at",),
}


class RestaurantEventContract:
    """Validate runtime events and produce their v1 wire document."""

    def normalize(
        self, event: EventEnvelope, expected_event_type: str | None = None
    ) -> dict[str, object]:
        self._validate_envelope(event, expected_event_type)
        data = self._normalize_data(event.event_type, event.data)
        return {
            "schema_version": event.schema_version,
            "event_id": event.event_id,
            "event_type": event.event_type,
            "domain": event.domain,
            "source": event.source,
            "occurred_at": _aware_iso(event.occurred_at, "occurred_at"),
            "run_id": event.run_id,
            "data": data,
        }

    def _validate_envelope(
        self, event: EventEnvelope, expected_event_type: str | None
    ) -> None:
        if event.schema_version != SCHEMA_VERSION:
            msg = f"unsupported restaurant schema_version: {event.schema_version}"
            raise ValueError(msg)
        if event.domain != "restaurant":
            msg = (
                "restaurant contract requires domain 'restaurant', "
                f"got {event.domain!r}"
            )
            raise ValueError(msg)
        if event.source not in EVENT_SOURCES:
            msg = (
                "restaurant contract requires source to be one of "
                f"{sorted(EVENT_SOURCES)}, got {event.source!r}"
            )
            raise ValueError(msg)
        if event.event_type not in _STRING_FIELDS:
            msg = f"unsupported restaurant event_type: {event.event_type}"
            raise ValueError(msg)
        if expected_event_type is not None and event.event_type != expected_event_type:
            msg = (
                f"event_type/schema mismatch: event={event.event_type!r}, "
                f"schema={expected_event_type!r}"
            )
            raise ValueError(msg)
        for field_name, value in (
            ("event_id", event.event_id),
            ("run_id", event.run_id),
        ):
            _non_empty_string(value, field_name)
        _aware_iso(event.occurred_at, "occurred_at")

    def _normalize_data(
        self, event_type: str, data: Mapping[str, object]
    ) -> dict[str, object]:
        expected_fields = (
            set(_STRING_FIELDS[event_type])
            | set(_INTEGER_FIELDS.get(event_type, ()))
            | set(_DECIMAL_FIELDS.get(event_type, ()))
            | set(_TIMESTAMP_FIELDS.get(event_type, ()))
        )
        if event_type == "order_created":
            expected_fields.add("items")
        actual_fields = set(data)
        if actual_fields != expected_fields:
            msg = (
                f"{event_type} data fields mismatch: "
                f"missing={sorted(expected_fields - actual_fields)}, "
                f"unexpected={sorted(actual_fields - expected_fields)}"
            )
            raise ValueError(msg)
        normalized: dict[str, object] = {}
        for field_name in _STRING_FIELDS[event_type]:
            normalized[field_name] = _non_empty_string(data[field_name], field_name)
        for field_name in _INTEGER_FIELDS.get(event_type, ()):
            normalized[field_name] = _positive_integer(data[field_name], field_name)
        for field_name in _DECIMAL_FIELDS.get(event_type, ()):
            normalized[field_name] = _decimal_string(data[field_name], field_name)
        for field_name in _TIMESTAMP_FIELDS.get(event_type, ()):
            value = data[field_name]
            if not isinstance(value, datetime):
                msg = f"{field_name} must be a timezone-aware datetime"
                raise ValueError(msg)
            normalized[field_name] = _aware_iso(value, field_name)
        if event_type == "order_created":
            normalized["items"] = _order_items(data.get("items"))
        return normalized


def expected_wire_fields(event_type: str) -> frozenset[str]:
    """Return the exact set of ``data`` keys a wire document must carry.

    Shared with downstream readers (Flink realtime job, Firehose transform,
    Bronze->Silver) so field-set expectations stay defined in one place.
    """
    if event_type not in _STRING_FIELDS:
        msg = f"unsupported restaurant event_type: {event_type}"
        raise ValueError(msg)
    fields = (
        set(_STRING_FIELDS[event_type])
        | set(_INTEGER_FIELDS.get(event_type, ()))
        | set(_DECIMAL_FIELDS.get(event_type, ()))
        | set(_TIMESTAMP_FIELDS.get(event_type, ()))
    )
    if event_type == "order_created":
        fields.add("items")
    return frozenset(fields)


def wire_field_kinds(event_type: str) -> dict[str, str]:
    """Map each ``data`` key of ``event_type`` to a coarse kind.

    Kinds: ``string``, ``integer``, ``decimal``, ``timestamp``, ``items``.
    """
    if event_type not in _STRING_FIELDS:
        msg = f"unsupported restaurant event_type: {event_type}"
        raise ValueError(msg)
    kinds: dict[str, str] = {}
    for field_name in _STRING_FIELDS[event_type]:
        kinds[field_name] = "string"
    for field_name in _INTEGER_FIELDS.get(event_type, ()):
        kinds[field_name] = "integer"
    for field_name in _DECIMAL_FIELDS.get(event_type, ()):
        kinds[field_name] = "decimal"
    for field_name in _TIMESTAMP_FIELDS.get(event_type, ()):
        kinds[field_name] = "timestamp"
    if event_type == "order_created":
        kinds["items"] = "items"
    return kinds


def known_event_types() -> frozenset[str]:
    """Return every restaurant event_type the contract recognises."""
    return frozenset(_STRING_FIELDS)


def _non_empty_string(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        msg = f"{field_name} must be a non-empty string"
        raise ValueError(msg)
    return value


def _order_items(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list) or not value:
        raise ValueError("order_created data field 'items' must be a non-empty list")
    normalized: list[dict[str, object]] = []
    menu_ids: set[str] = set()
    for item in value:
        if not isinstance(item, Mapping) or set(item) != {
            "menu_id",
            "quantity",
            "unit_price",
        }:
            raise ValueError(
                "order_created items must contain menu_id, quantity, unit_price"
            )
        menu_id = _non_empty_string(item["menu_id"], "items.menu_id")
        if menu_id in menu_ids:
            raise ValueError("order_created items must not duplicate menu_id")
        menu_ids.add(menu_id)
        normalized.append(
            {
                "menu_id": menu_id,
                "quantity": _positive_integer(item["quantity"], "items.quantity"),
                "unit_price": _positive_integer(item["unit_price"], "items.unit_price"),
            }
        )
    return normalized


def _positive_integer(value: object, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        msg = f"{field_name} must be a positive integer"
        raise ValueError(msg)
    return value


def _decimal_string(value: object, field_name: str) -> str:
    if not isinstance(value, Decimal):
        msg = f"{field_name} must be a Decimal"
        raise ValueError(msg)
    return str(value)


def _aware_iso(value: datetime, field_name: str) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = f"{field_name} must be a timezone-aware datetime"
        raise ValueError(msg)
    return value.isoformat()


def restaurant_contract() -> RestaurantEventContract:
    """Create the immutable Restaurant Event Contract v1."""
    return RestaurantEventContract()
