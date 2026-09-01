"""Portable final operational state for Historical-to-Realtime bootstrap."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from app.domains.restaurant.inventory import InventoryBalance, InventoryState
from app.domains.restaurant.models import IngredientUnit
from app.domains.restaurant.procurement import (
    PendingPurchaseOrderState,
    ProcurementProcessor,
    PurchaseOrder,
    ReorderPolicy,
)

SNAPSHOT_SCHEMA_VERSION = "1.1"


@dataclass(frozen=True, slots=True)
class HistoricalOperationalSnapshot:
    """State export, deliberately separate from the EventEnvelope contract."""

    snapshot_schema_version: str
    snapshot_at: datetime
    run_id: str
    inventory: tuple[InventoryBalance, ...]
    pending_purchase_orders: tuple[PurchaseOrder, ...]
    inventory_policies: tuple[ReorderPolicy, ...]

    def __post_init__(self) -> None:
        _require_aware(self.snapshot_at, "snapshot_at")
        if not self.snapshot_schema_version or not self.run_id:
            msg = "snapshot schema version and run_id must not be empty"
            raise ValueError(msg)

    @classmethod
    def from_runtime(
        cls,
        snapshot_at: datetime,
        run_id: str,
        inventory: InventoryState,
        pending_orders: PendingPurchaseOrderState,
        procurement: ProcurementProcessor,
    ) -> HistoricalOperationalSnapshot:
        balances = inventory.balances()
        active_store_ids = {balance.store_id for balance in balances}
        return cls(
            SNAPSHOT_SCHEMA_VERSION,
            snapshot_at,
            run_id,
            balances,
            tuple(
                order
                for order in pending_orders.orders()
                if order.store_id in active_store_ids
            ),
            tuple(
                policy
                for policy in procurement.reorder_policies
                if policy.store_id in active_store_ids
            ),
        )

    def as_dict(self) -> dict[str, object]:
        return {
            "snapshot_schema_version": self.snapshot_schema_version,
            "snapshot_at": self.snapshot_at.isoformat(),
            "run_id": self.run_id,
            "inventory": [
                {
                    "store_id": item.store_id,
                    "ingredient_id": item.ingredient_id,
                    "quantity": str(item.quantity),
                    "unit": item.unit.value,
                    "version": item.version,
                }
                for item in self.inventory
            ],
            "pending_purchase_orders": [
                {
                    "purchase_order_id": item.purchase_order_id,
                    "store_id": item.store_id,
                    "supplier_id": item.supplier_id,
                    "ingredient_id": item.ingredient_id,
                    "ordered_quantity": str(item.ordered_quantity),
                    "unit": item.unit.value,
                    "ordered_at": item.ordered_at.isoformat(),
                    "expected_at": item.expected_at.isoformat(),
                    "run_id": item.run_id,
                    "version": item.version,
                }
                for item in self.pending_purchase_orders
            ],
            "inventory_policies": [
                {
                    "store_id": item.store_id,
                    "ingredient_id": item.ingredient_id,
                    "reorder_point": str(item.reorder_point),
                    "target_quantity": str(item.target_quantity),
                }
                for item in self.inventory_policies
            ],
        }

    def to_json_bytes(self) -> bytes:
        return (
            json.dumps(self.as_dict(), ensure_ascii=False, indent=2) + "\n"
        ).encode()

    def write(self, path: Path) -> None:
        """Write one atomic, byte-stable state file."""
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = path.with_suffix(f"{path.suffix}.tmp")
        temporary_path.write_bytes(self.to_json_bytes())
        temporary_path.replace(path)

    @classmethod
    def load(cls, path: Path) -> HistoricalOperationalSnapshot:
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError as error:
            msg = f"snapshot file does not exist: {path}"
            raise ValueError(msg) from error
        except json.JSONDecodeError as error:
            msg = f"snapshot file is not valid JSON: {path}"
            raise ValueError(msg) from error
        if not isinstance(document, dict):
            msg = "snapshot must be a JSON object"
            raise ValueError(msg)
        return cls(
            _string(document, "snapshot_schema_version"),
            _datetime(document, "snapshot_at"),
            _string(document, "run_id"),
            tuple(_inventory_balance(item) for item in _records(document, "inventory")),
            tuple(
                _purchase_order(item)
                for item in _records(document, "pending_purchase_orders")
            ),
            tuple(
                _reorder_policy(item)
                for item in _records(document, "inventory_policies")
            ),
        )


def _records(document: dict[str, Any], name: str) -> list[dict[str, Any]]:
    records = document.get(name)
    if not isinstance(records, list) or not all(
        isinstance(item, dict) for item in records
    ):
        msg = f"snapshot '{name}' must be a record list"
        raise ValueError(msg)
    return records


def _inventory_balance(record: dict[str, Any]) -> InventoryBalance:
    return InventoryBalance(
        _string(record, "store_id"),
        _string(record, "ingredient_id"),
        _decimal(record, "quantity"),
        _unit(record),
        _non_negative_int(record, "version"),
    )


def _purchase_order(record: dict[str, Any]) -> PurchaseOrder:
    return PurchaseOrder(
        _string(record, "purchase_order_id"),
        _string(record, "store_id"),
        _string(record, "supplier_id"),
        _string(record, "ingredient_id"),
        _decimal(record, "ordered_quantity"),
        _unit(record),
        _datetime(record, "ordered_at"),
        _datetime(record, "expected_at"),
        _string(record, "run_id"),
        _positive_int(record, "version"),
    )


def _reorder_policy(record: dict[str, Any]) -> ReorderPolicy:
    return ReorderPolicy(
        _string(record, "store_id"),
        _string(record, "ingredient_id"),
        _decimal(record, "reorder_point"),
        _decimal(record, "target_quantity"),
    )


def _string(record: dict[str, Any], name: str) -> str:
    value = record.get(name)
    if not isinstance(value, str) or not value:
        msg = f"snapshot '{name}' must be a non-empty string"
        raise ValueError(msg)
    return value


def _decimal(record: dict[str, Any], name: str) -> Decimal:
    try:
        return Decimal(_string(record, name))
    except ValueError as error:
        msg = f"snapshot '{name}' must be a decimal string"
        raise ValueError(msg) from error


def _non_negative_int(record: dict[str, Any], name: str) -> int:
    value = record.get(name)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"snapshot '{name}' must be a non-negative integer")
    return value


def _positive_int(record: dict[str, Any], name: str) -> int:
    value = _non_negative_int(record, name)
    if value == 0:
        raise ValueError(f"snapshot '{name}' must be positive")
    return value


def _unit(record: dict[str, Any]) -> IngredientUnit:
    try:
        return IngredientUnit(_string(record, "unit"))
    except ValueError as error:
        msg = "snapshot unit is not supported"
        raise ValueError(msg) from error


def _datetime(record: dict[str, Any], name: str) -> datetime:
    try:
        value = datetime.fromisoformat(_string(record, name))
    except ValueError as error:
        msg = f"snapshot '{name}' must be an ISO-8601 datetime"
        raise ValueError(msg) from error
    _require_aware(value, name)
    return value


def _require_aware(value: datetime, name: str) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        msg = f"snapshot '{name}' must include timezone information"
        raise ValueError(msg)
