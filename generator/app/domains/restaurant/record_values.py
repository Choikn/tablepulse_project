"""Shared value parsing for restaurant seed records."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any


def required_string(record: dict[str, Any], field_name: str) -> str:
    """Return a required non-empty string field from a seed record."""
    value = record.get(field_name)
    if not isinstance(value, str) or not value:
        msg = f"'{field_name}' must be a non-empty string"
        raise ValueError(msg)
    return value


def decimal_value(record: dict[str, Any], field_name: str) -> Decimal:
    """Convert a seed record field to Decimal using its string representation."""
    try:
        return Decimal(str(record.get(field_name)))
    except (InvalidOperation, ValueError) as error:
        msg = f"'{field_name}' must be a decimal number"
        raise ValueError(msg) from error
