"""One-time Historical Snapshot 1.1 bootstrap for PostgreSQL operational state."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime
from uuid import uuid4

from backend.app.db_models import (
    BootstrapMetadata,
    InventoryMovementRecord,
    InventoryPolicyRecord,
    InventoryRecord,
    PurchaseOrderRecord,
    StoreOperationalStatusRecord,
)
from backend.app.master_data import BackendMasterData
from backend.app.postgres_master_data import bootstrap_postgres_master_data
from backend.app.snapshot import HistoricalSnapshot
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

BOOTSTRAP_KEY = "historical_snapshot_v1"


@dataclass(frozen=True, slots=True)
class PostgresBootstrapResult:
    applied: bool
    snapshot_run_id: str


def bootstrap_postgres_from_snapshot(
    session: Session,
    master_data: BackendMasterData,
    snapshot: HistoricalSnapshot,
    now: Callable[[], datetime],
) -> PostgresBootstrapResult:
    """Initialize once; an existing marker always wins over a new Snapshot."""
    # Stable Master Data is independent of, and must precede, Snapshot state.
    bootstrap_postgres_master_data(session, master_data)
    transaction_time = now()
    _validate_snapshot_records(snapshot)
    with session.begin():
        claim = session.execute(
            insert(BootstrapMetadata)
            .values(
                bootstrap_key=BOOTSTRAP_KEY,
                snapshot_schema_version=snapshot.snapshot_schema_version,
                snapshot_at=snapshot.snapshot_at,
                snapshot_run_id=snapshot.run_id,
                bootstrapped_at=transaction_time,
            )
            .on_conflict_do_nothing(index_elements=["bootstrap_key"])
            .returning(BootstrapMetadata.bootstrap_key)
        ).scalar_one_or_none()
        if claim is None:
            existing = session.get(BootstrapMetadata, BOOTSTRAP_KEY)
            if existing is None:
                raise RuntimeError("bootstrap marker claim did not return a record")
            return PostgresBootstrapResult(False, existing.snapshot_run_id)

        initialized_store_ids = {item.store_id for item in snapshot.inventory}
        session.add_all(
            StoreOperationalStatusRecord(
                store_id=store.store_id,
                status=(
                    "INITIALIZED"
                    if store.store_id in initialized_store_ids
                    else "NOT_INITIALIZED"
                ),
                initialized_at=(
                    transaction_time
                    if store.store_id in initialized_store_ids
                    else None
                ),
                bootstrap_source="historical_snapshot",
            )
            for store in master_data.stores
        )
        for balance in snapshot.inventory:
            session.add(
                InventoryRecord(
                    store_id=balance.store_id,
                    ingredient_id=balance.ingredient_id,
                    quantity=balance.quantity,
                    unit=balance.unit,
                    version=balance.version,
                )
            )
            session.add(
                InventoryMovementRecord(
                    movement_id=uuid4(),
                    store_id=balance.store_id,
                    ingredient_id=balance.ingredient_id,
                    movement_type="OPENING_BALANCE",
                    quantity_delta=balance.quantity,
                    unit=balance.unit,
                    reference_type="HISTORICAL_SNAPSHOT",
                    reference_id=snapshot.run_id,
                    occurred_at=snapshot.snapshot_at,
                    created_at=transaction_time,
                    reason="SNAPSHOT_BOOTSTRAP",
                )
            )
        session.add_all(
            InventoryPolicyRecord(
                store_id=policy.store_id,
                ingredient_id=policy.ingredient_id,
                reorder_point=policy.reorder_point,
                target_quantity=policy.target_quantity,
            )
            for policy in snapshot.inventory_policies
        )
        session.add_all(
            PurchaseOrderRecord(
                purchase_order_id=purchase_order.purchase_order_id,
                store_id=purchase_order.store_id,
                supplier_id=purchase_order.supplier_id,
                ingredient_id=purchase_order.ingredient_id,
                ordered_quantity=purchase_order.ordered_quantity,
                unit=purchase_order.unit,
                ordered_at=purchase_order.ordered_at,
                expected_at=purchase_order.expected_at,
                run_id=purchase_order.run_id,
                status="ORDERED",
                version=purchase_order.version,
            )
            for purchase_order in snapshot.pending_purchase_orders
        )
    return PostgresBootstrapResult(True, snapshot.run_id)


def _validate_snapshot_records(snapshot: HistoricalSnapshot) -> None:
    _ensure_unique((item.store_id, item.ingredient_id) for item in snapshot.inventory)
    _ensure_unique(
        (item.store_id, item.ingredient_id) for item in snapshot.inventory_policies
    )
    _ensure_unique(item.purchase_order_id for item in snapshot.pending_purchase_orders)


def _ensure_unique(values: Iterable[object]) -> None:
    materialized = tuple(values)
    if len(materialized) != len(set(materialized)):
        raise ValueError("snapshot contains duplicate operational state records")
