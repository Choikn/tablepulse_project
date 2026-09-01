"""Atomic file persistence for Backend RuntimeState only."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from threading import RLock
from typing import Any

from backend.app.state import (
    RUNTIME_SCHEMA_VERSION,
    OrderStatus,
    PurchaseOrderStatus,
    RuntimeInventory,
    RuntimeInventoryPolicy,
    RuntimeOrder,
    RuntimeOrderItem,
    RuntimePurchaseOrder,
    RuntimeState,
    StoreInitializationStatus,
)

StateUpdate = tuple[RuntimeState, object]


class FileRuntimeStore:
    """Own RuntimeState persistence and preserve a lock for future transactions."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = RLock()

    @property
    def path(self) -> Path:
        return self._path

    def load_or_bootstrap(self, factory: Callable[[], RuntimeState]) -> RuntimeState:
        with self._lock:
            if self._path.exists():
                return self._load_unlocked()
            state = factory()
            self._write_unlocked(state)
            return state

    def load(self) -> RuntimeState:
        with self._lock:
            return self._load_unlocked()

    def save(self, state: RuntimeState) -> None:
        with self._lock:
            self._write_unlocked(state)

    def update(self, mutator: Callable[[RuntimeState], StateUpdate]) -> object:
        """Run one validate/build/commit mutation under the file-state lock."""
        with self._lock:
            state = self._load_unlocked()
            updated_state, result = mutator(state)
            self._write_unlocked(updated_state)
            return result

    def _load_unlocked(self) -> RuntimeState:
        try:
            document = json.loads(self._path.read_text(encoding="utf-8"))
        except FileNotFoundError as error:
            msg = f"runtime state file does not exist: {self._path}"
            raise ValueError(msg) from error
        except json.JSONDecodeError as error:
            msg = f"runtime state file is not valid JSON: {self._path}"
            raise ValueError(msg) from error
        if not isinstance(document, dict):
            raise ValueError("runtime state must be a JSON object")
        if _string(document, "runtime_schema_version") != RUNTIME_SCHEMA_VERSION:
            raise ValueError("unsupported runtime state schema version")
        return RuntimeState(
            RUNTIME_SCHEMA_VERSION,
            _datetime(document, "bootstrapped_at"),
            _string(document, "bootstrap_source"),
            _datetime(document, "source_snapshot_at"),
            _string(document, "source_snapshot_run_id"),
            tuple(_inventory(item) for item in _records(document, "inventory")),
            tuple(_policy(item) for item in _records(document, "inventory_policies")),
            tuple(
                _purchase_order(item) for item in _records(document, "purchase_orders")
            ),
            tuple(_order(item) for item in _records(document, "orders")),
            _statuses(document),
        )

    def _write_unlocked(self, state: RuntimeState) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = self._path.with_suffix(f"{self._path.suffix}.tmp")
        try:
            with temporary_path.open("w", encoding="utf-8") as output:
                json.dump(state.as_dict(), output, ensure_ascii=False, indent=2)
                output.write("\n")
                output.flush()
                os.fsync(output.fileno())
            temporary_path.replace(self._path)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()


def _records(document: dict[str, Any], name: str) -> list[dict[str, Any]]:
    value = document.get(name)
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ValueError(f"runtime state '{name}' must be a record list")
    return value


def _inventory(item: dict[str, Any]) -> RuntimeInventory:
    return RuntimeInventory(
        _string(item, "store_id"),
        _string(item, "ingredient_id"),
        _decimal(item, "quantity"),
        _string(item, "unit"),
        _non_negative_int(item, "version"),
    )


def _policy(item: dict[str, Any]) -> RuntimeInventoryPolicy:
    return RuntimeInventoryPolicy(
        _string(item, "store_id"),
        _string(item, "ingredient_id"),
        _decimal(item, "reorder_point"),
        _decimal(item, "target_quantity"),
    )


def _purchase_order(item: dict[str, Any]) -> RuntimePurchaseOrder:
    received_at = item.get("received_at")
    if received_at is not None and not isinstance(received_at, str):
        raise ValueError("runtime purchase order received_at must be a string or null")
    try:
        status = PurchaseOrderStatus(_string(item, "status"))
    except ValueError as error:
        raise ValueError("runtime purchase order status is not supported") from error
    return RuntimePurchaseOrder(
        _string(item, "purchase_order_id"),
        _string(item, "store_id"),
        _string(item, "supplier_id"),
        _string(item, "ingredient_id"),
        _decimal(item, "ordered_quantity"),
        _string(item, "unit"),
        _datetime(item, "ordered_at"),
        _datetime(item, "expected_at"),
        _string(item, "run_id"),
        status,
        datetime.fromisoformat(received_at) if received_at else None,
        _positive_int(item, "version"),
    )


def _order(item: dict[str, Any]) -> RuntimeOrder:
    try:
        status = OrderStatus(_string(item, "status"))
    except ValueError as error:
        msg = "runtime order status is not supported"
        raise ValueError(msg) from error
    return RuntimeOrder(
        _string(item, "order_id"),
        _string(item, "store_id"),
        tuple(
            RuntimeOrderItem(
                _string(line, "menu_id"),
                _positive_int(line, "quantity"),
                _positive_int(line, "unit_price"),
            )
            for line in _records(item, "items")
        ),
        _positive_int(item, "total_amount"),
        _datetime(item, "created_at"),
        status,
    )


def _statuses(document: dict[str, Any]) -> dict[str, StoreInitializationStatus]:
    value = document.get("store_initialization_status")
    if not isinstance(value, dict):
        raise ValueError("runtime state store_initialization_status must be an object")
    try:
        return {
            str(key): StoreInitializationStatus(item) for key, item in value.items()
        }
    except ValueError as error:
        msg = "runtime store initialization status is not supported"
        raise ValueError(msg) from error


def _string(document: dict[str, Any], name: str) -> str:
    value = document.get(name)
    if not isinstance(value, str) or not value:
        raise ValueError(f"runtime state '{name}' must be a non-empty string")
    return value


def _decimal(document: dict[str, Any], name: str) -> Decimal:
    try:
        return Decimal(_string(document, name))
    except InvalidOperation as error:
        raise ValueError(f"runtime state '{name}' must be a decimal string") from error


def _positive_int(document: dict[str, Any], name: str) -> int:
    value = document.get(name)
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"runtime state '{name}' must be a positive integer")
    return value


def _non_negative_int(document: dict[str, Any], name: str) -> int:
    value = document.get(name)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"runtime state '{name}' must be a non-negative integer")
    return value


def _datetime(document: dict[str, Any], name: str) -> datetime:
    try:
        value = datetime.fromisoformat(_string(document, name))
    except ValueError as error:
        msg = f"runtime state '{name}' must be an ISO-8601 datetime"
        raise ValueError(msg) from error
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"runtime state '{name}' must include timezone information")
    return value
