"""Reader for Generator HistoricalOperationalSnapshot JSON exports."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

SNAPSHOT_SCHEMA_VERSION = "1.1"


@dataclass(frozen=True, slots=True)
class SnapshotInventory:
    store_id: str
    ingredient_id: str
    quantity: Decimal
    unit: str
    version: int


@dataclass(frozen=True, slots=True)
class SnapshotPurchaseOrder:
    purchase_order_id: str
    store_id: str
    supplier_id: str
    ingredient_id: str
    ordered_quantity: Decimal
    unit: str
    ordered_at: datetime
    expected_at: datetime
    run_id: str
    version: int


@dataclass(frozen=True, slots=True)
class SnapshotInventoryPolicy:
    store_id: str
    ingredient_id: str
    reorder_point: Decimal
    target_quantity: Decimal


@dataclass(frozen=True, slots=True)
class HistoricalSnapshot:
    snapshot_schema_version: str
    snapshot_at: datetime
    run_id: str
    inventory: tuple[SnapshotInventory, ...]
    pending_purchase_orders: tuple[SnapshotPurchaseOrder, ...]
    inventory_policies: tuple[SnapshotInventoryPolicy, ...]


def load_historical_snapshot(path: Path) -> HistoricalSnapshot:
    """Read the HistoricalOperationalSnapshot 1.1 contract."""
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as error:
        raise ValueError(f"snapshot file does not exist: {path}") from error
    except json.JSONDecodeError as error:
        raise ValueError(f"snapshot file is not valid JSON: {path}") from error
    if not isinstance(document, dict):
        raise ValueError("snapshot must be a JSON object")
    version = _string(document, "snapshot_schema_version")
    if version != SNAPSHOT_SCHEMA_VERSION:
        raise ValueError(f"unsupported snapshot schema version: {version}")
    return HistoricalSnapshot(
        version,
        _datetime(document, "snapshot_at"),
        _string(document, "run_id"),
        tuple(_inventory(item) for item in _records(document, "inventory")),
        tuple(
            _purchase_order(item)
            for item in _records(document, "pending_purchase_orders")
        ),
        tuple(_policy(item) for item in _records(document, "inventory_policies")),
    )


def _inventory(item: dict[str, Any]) -> SnapshotInventory:
    return SnapshotInventory(
        _string(item, "store_id"),
        _string(item, "ingredient_id"),
        _decimal(item, "quantity"),
        _string(item, "unit"),
        _non_negative_int(item, "version"),
    )


def _purchase_order(item: dict[str, Any]) -> SnapshotPurchaseOrder:
    return SnapshotPurchaseOrder(
        _string(item, "purchase_order_id"),
        _string(item, "store_id"),
        _string(item, "supplier_id"),
        _string(item, "ingredient_id"),
        _decimal(item, "ordered_quantity"),
        _string(item, "unit"),
        _datetime(item, "ordered_at"),
        _datetime(item, "expected_at"),
        _string(item, "run_id"),
        _positive_int(item, "version"),
    )


def _policy(item: dict[str, Any]) -> SnapshotInventoryPolicy:
    return SnapshotInventoryPolicy(
        _string(item, "store_id"),
        _string(item, "ingredient_id"),
        _decimal(item, "reorder_point"),
        _decimal(item, "target_quantity"),
    )


def _records(document: dict[str, Any], name: str) -> list[dict[str, Any]]:
    value = document.get(name)
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ValueError(f"snapshot '{name}' must be a record list")
    return value


def _string(document: dict[str, Any], name: str) -> str:
    value = document.get(name)
    if not isinstance(value, str) or not value:
        raise ValueError(f"snapshot '{name}' must be a non-empty string")
    return value


def _decimal(document: dict[str, Any], name: str) -> Decimal:
    try:
        return Decimal(_string(document, name))
    except InvalidOperation as error:
        raise ValueError(f"snapshot '{name}' must be a decimal string") from error


def _non_negative_int(document: dict[str, Any], name: str) -> int:
    value = document.get(name)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"snapshot '{name}' must be a non-negative integer")
    return value


def _positive_int(document: dict[str, Any], name: str) -> int:
    value = _non_negative_int(document, name)
    if value == 0:
        raise ValueError(f"snapshot '{name}' must be positive")
    return value


def _datetime(document: dict[str, Any], name: str) -> datetime:
    try:
        value = datetime.fromisoformat(_string(document, name))
    except ValueError as error:
        raise ValueError(f"snapshot '{name}' must be an ISO-8601 datetime") from error
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"snapshot '{name}' must include timezone information")
    return value
