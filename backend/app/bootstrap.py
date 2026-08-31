"""Historical Snapshot to Backend RuntimeState bootstrap adapter."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from backend.app.master_data import BackendMasterData
from backend.app.snapshot import HistoricalSnapshot
from backend.app.state import (
    RUNTIME_SCHEMA_VERSION,
    PurchaseOrderStatus,
    RuntimeInventory,
    RuntimeInventoryPolicy,
    RuntimePurchaseOrder,
    RuntimeState,
    StoreInitializationStatus,
)


def bootstrap_from_snapshot(
    master_data: BackendMasterData,
    snapshot: HistoricalSnapshot,
    now: Callable[[], datetime],
) -> RuntimeState:
    """Create initial Backend state without inventing missing Store state."""
    initialized = {item.store_id for item in snapshot.inventory}
    statuses = {
        store.store_id: (
            StoreInitializationStatus.INITIALIZED
            if store.store_id in initialized
            else StoreInitializationStatus.NOT_INITIALIZED
        )
        for store in master_data.stores
    }
    return RuntimeState(
        RUNTIME_SCHEMA_VERSION,
        now(),
        "snapshot",
        snapshot.snapshot_at,
        snapshot.run_id,
        tuple(
            RuntimeInventory(
                item.store_id,
                item.ingredient_id,
                item.quantity,
                item.unit,
                item.version,
            )
            for item in snapshot.inventory
        ),
        tuple(
            RuntimeInventoryPolicy(
                item.store_id,
                item.ingredient_id,
                item.reorder_point,
                item.target_quantity,
            )
            for item in snapshot.inventory_policies
        ),
        tuple(
            RuntimePurchaseOrder(
                item.purchase_order_id,
                item.store_id,
                item.supplier_id,
                item.ingredient_id,
                item.ordered_quantity,
                item.unit,
                item.ordered_at,
                item.expected_at,
                item.run_id,
                PurchaseOrderStatus.ORDERED,
                None,
                item.version,
            )
            for item in snapshot.pending_purchase_orders
        ),
        (),
        statuses,
    )
