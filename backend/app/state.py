"""File-backed operational state; separate from immutable Master Data."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

RUNTIME_SCHEMA_VERSION = "1.1"


class StoreInitializationStatus(StrEnum):
    INITIALIZED = "INITIALIZED"
    NOT_INITIALIZED = "NOT_INITIALIZED"


class PurchaseOrderStatus(StrEnum):
    ORDERED = "ORDERED"
    RECEIVED = "RECEIVED"


class OrderStatus(StrEnum):
    CONFIRMED = "CONFIRMED"


@dataclass(frozen=True, slots=True)
class RuntimeInventory:
    store_id: str
    ingredient_id: str
    quantity: Decimal
    unit: str
    version: int = 0


@dataclass(frozen=True, slots=True)
class RuntimeInventoryPolicy:
    store_id: str
    ingredient_id: str
    reorder_point: Decimal
    target_quantity: Decimal


@dataclass(frozen=True, slots=True)
class RuntimePurchaseOrder:
    purchase_order_id: str
    store_id: str
    supplier_id: str
    ingredient_id: str
    ordered_quantity: Decimal
    unit: str
    ordered_at: datetime
    expected_at: datetime
    run_id: str
    status: PurchaseOrderStatus
    received_at: datetime | None = None
    version: int = 1


@dataclass(frozen=True, slots=True)
class RuntimeOrder:
    order_id: str
    store_id: str
    items: tuple[RuntimeOrderItem, ...]
    total_amount: int
    created_at: datetime
    status: OrderStatus


@dataclass(frozen=True, slots=True)
class RuntimeOrderItem:
    menu_id: str
    quantity: int
    unit_price: int


@dataclass(frozen=True, slots=True)
class RuntimeState:
    runtime_schema_version: str
    bootstrapped_at: datetime
    bootstrap_source: str
    source_snapshot_at: datetime
    source_snapshot_run_id: str
    inventory: tuple[RuntimeInventory, ...]
    inventory_policies: tuple[RuntimeInventoryPolicy, ...]
    purchase_orders: tuple[RuntimePurchaseOrder, ...]
    orders: tuple[RuntimeOrder, ...]
    store_initialization_status: dict[str, StoreInitializationStatus]

    def status_for(self, store_id: str) -> StoreInitializationStatus:
        try:
            return self.store_initialization_status[store_id]
        except KeyError as error:
            msg = f"unknown store initialization status: {store_id}"
            raise ValueError(msg) from error

    def as_dict(self) -> dict[str, object]:
        return {
            "runtime_schema_version": self.runtime_schema_version,
            "bootstrapped_at": self.bootstrapped_at.isoformat(),
            "bootstrap_source": self.bootstrap_source,
            "source_snapshot_at": self.source_snapshot_at.isoformat(),
            "source_snapshot_run_id": self.source_snapshot_run_id,
            "inventory": [
                {
                    "store_id": item.store_id,
                    "ingredient_id": item.ingredient_id,
                    "quantity": str(item.quantity),
                    "unit": item.unit,
                    "version": item.version,
                }
                for item in self.inventory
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
            "purchase_orders": [
                {
                    "purchase_order_id": item.purchase_order_id,
                    "store_id": item.store_id,
                    "supplier_id": item.supplier_id,
                    "ingredient_id": item.ingredient_id,
                    "ordered_quantity": str(item.ordered_quantity),
                    "unit": item.unit,
                    "ordered_at": item.ordered_at.isoformat(),
                    "expected_at": item.expected_at.isoformat(),
                    "run_id": item.run_id,
                    "status": item.status.value,
                    "received_at": (
                        item.received_at.isoformat() if item.received_at else None
                    ),
                    "version": item.version,
                }
                for item in self.purchase_orders
            ],
            "orders": [
                {
                    "order_id": item.order_id,
                    "store_id": item.store_id,
                    "items": [
                        {
                            "menu_id": line.menu_id,
                            "quantity": line.quantity,
                            "unit_price": line.unit_price,
                        }
                        for line in item.items
                    ],
                    "total_amount": item.total_amount,
                    "created_at": item.created_at.isoformat(),
                    "status": item.status.value,
                }
                for item in self.orders
            ],
            "store_initialization_status": {
                key: value.value
                for key, value in sorted(self.store_initialization_status.items())
            },
        }
