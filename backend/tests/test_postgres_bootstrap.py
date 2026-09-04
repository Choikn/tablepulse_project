"""D7-A PostgreSQL schema and Historical Snapshot bootstrap integration tests."""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
from uuid import uuid4

import pytest
from backend.app.db_models import (
    AreaRecord,
    BootstrapMetadata,
    IngredientRecord,
    InventoryMovementRecord,
    InventoryPolicyRecord,
    InventoryRecord,
    MenuRecord,
    OutboxEventRecord,
    PurchaseOrderRecord,
    RecipeRecord,
    StoreMenuRecord,
    StoreOperationalStatusRecord,
    StoreRecord,
    SupplierRecord,
)
from backend.app.master_data import load_master_data
from backend.app.postgres_bootstrap import (
    BOOTSTRAP_KEY,
    bootstrap_postgres_from_snapshot,
)
from backend.app.snapshot import load_historical_snapshot
from sqlalchemy import func, select

pytestmark = pytest.mark.postgres


def test_master_seed_is_persisted_before_operational_snapshot(
    postgres_session_factory, settings, fixed_now
) -> None:
    master_data = load_master_data(settings.master_data_dir)
    snapshot = load_historical_snapshot(settings.snapshot_path)
    with postgres_session_factory() as session:
        bootstrap_postgres_from_snapshot(
            session, master_data, snapshot, lambda: fixed_now
        )

    with postgres_session_factory() as session:
        assert session.scalar(select(func.count()).select_from(AreaRecord)) == len(
            master_data.areas
        )
        assert session.scalar(select(func.count()).select_from(StoreRecord)) == len(
            master_data.stores
        )
        assert session.scalar(select(func.count()).select_from(MenuRecord)) == len(
            master_data.menus
        )
        assert session.scalar(select(func.count()).select_from(StoreMenuRecord)) == len(
            master_data.store_menus
        )
        assert session.scalar(
            select(func.count()).select_from(IngredientRecord)
        ) == len(master_data.ingredients)
        assert session.scalar(select(func.count()).select_from(RecipeRecord)) == len(
            master_data.recipes
        )
        assert session.scalar(select(func.count()).select_from(SupplierRecord)) == len(
            master_data.suppliers
        )
        store = session.get(StoreRecord, "STORE-001")
        ingredient = session.get(IngredientRecord, "ING-001")
        supplier = session.get(SupplierRecord, "SUP-001")
    assert store is not None and store.area_id == "AREA-001"
    assert ingredient is not None and ingredient.supplier_id == "SUP-001"
    assert supplier is not None and supplier.lead_time_days == 2


def test_snapshot_bootstrap_creates_projection_opening_ledger_and_statuses(
    postgres_session_factory, settings, fixed_now
) -> None:
    master_data = load_master_data(settings.master_data_dir)
    snapshot = load_historical_snapshot(settings.snapshot_path)

    with postgres_session_factory() as session:
        result = bootstrap_postgres_from_snapshot(
            session, master_data, snapshot, lambda: fixed_now
        )
    assert result.applied is True

    with postgres_session_factory() as session:
        inventory = session.scalars(select(InventoryRecord)).all()
        movements = session.scalars(select(InventoryMovementRecord)).all()
        policies = session.scalars(select(InventoryPolicyRecord)).all()
        purchase_orders = session.scalars(select(PurchaseOrderRecord)).all()
        statuses = {
            row.store_id: row.status
            for row in session.scalars(select(StoreOperationalStatusRecord))
        }
        marker = session.get(BootstrapMetadata, BOOTSTRAP_KEY)
        outbox_count = session.scalar(
            select(func.count()).select_from(OutboxEventRecord)
        )

    assert len(inventory) == len(snapshot.inventory)
    assert len(movements) == len(snapshot.inventory)
    assert {row.movement_type for row in movements} == {"OPENING_BALANCE"}
    assert all(row.reference_type == "HISTORICAL_SNAPSHOT" for row in movements)
    assert all(row.reference_id == snapshot.run_id for row in movements)
    assert len(policies) == len(snapshot.inventory_policies)
    assert len(purchase_orders) == len(snapshot.pending_purchase_orders)
    assert all(row.status == "ORDERED" for row in purchase_orders)
    assert statuses["STORE-001"] == "INITIALIZED"
    assert statuses["STORE-002"] == "NOT_INITIALIZED"
    assert marker is not None
    assert marker.snapshot_run_id == snapshot.run_id
    assert outbox_count == 0

    movement_totals = {
        (store_id, ingredient_id): quantity
        for store_id, ingredient_id, quantity in _movement_totals(
            postgres_session_factory
        )
    }
    assert movement_totals == {
        (row.store_id, row.ingredient_id): row.quantity for row in inventory
    }


def test_existing_bootstrap_marker_prevents_snapshot_reapplication(
    postgres_session_factory, settings, fixed_now
) -> None:
    master_data = load_master_data(settings.master_data_dir)
    snapshot = load_historical_snapshot(settings.snapshot_path)
    with postgres_session_factory() as session:
        first = bootstrap_postgres_from_snapshot(
            session, master_data, snapshot, lambda: fixed_now
        )
    changed_balance = replace(snapshot.inventory[0], quantity=Decimal("1"))
    changed_snapshot = replace(
        snapshot,
        run_id="historical-run-changed",
        inventory=(changed_balance, *snapshot.inventory[1:]),
    )
    with postgres_session_factory() as session:
        second = bootstrap_postgres_from_snapshot(
            session, master_data, changed_snapshot, lambda: fixed_now
        )
    assert first.applied is True
    assert second.applied is False
    assert second.snapshot_run_id == snapshot.run_id

    with postgres_session_factory() as session:
        balance = session.get(
            InventoryRecord,
            (snapshot.inventory[0].store_id, snapshot.inventory[0].ingredient_id),
        )
        marker = session.get(BootstrapMetadata, BOOTSTRAP_KEY)
    assert balance is not None
    assert balance.quantity == snapshot.inventory[0].quantity
    assert marker is not None
    assert marker.snapshot_run_id == snapshot.run_id


def test_movement_identity_is_not_a_generic_polymorphic_unique_constraint(
    postgres_session_factory, settings, fixed_now
) -> None:
    master_data = load_master_data(settings.master_data_dir)
    snapshot = load_historical_snapshot(settings.snapshot_path)
    with postgres_session_factory() as session:
        bootstrap_postgres_from_snapshot(
            session, master_data, snapshot, lambda: fixed_now
        )

    shared_reference = "future-adjustment-reference"
    with postgres_session_factory.begin() as session:
        session.add_all(
            (
                InventoryMovementRecord(
                    movement_id=uuid4(),
                    store_id="STORE-001",
                    ingredient_id="ING-001",
                    movement_type="ADJUSTMENT",
                    quantity_delta=Decimal("-1"),
                    unit="g",
                    reference_type="INVENTORY_ADJUSTMENT",
                    reference_id=shared_reference,
                    occurred_at=fixed_now,
                    created_at=fixed_now,
                ),
                InventoryMovementRecord(
                    movement_id=uuid4(),
                    store_id="STORE-001",
                    ingredient_id="ING-001",
                    movement_type="ADJUSTMENT",
                    quantity_delta=Decimal("-2"),
                    unit="g",
                    reference_type="INVENTORY_ADJUSTMENT",
                    reference_id=shared_reference,
                    occurred_at=fixed_now,
                    created_at=fixed_now,
                ),
            )
        )

    with postgres_session_factory() as session:
        count = session.scalar(
            select(func.count())
            .select_from(InventoryMovementRecord)
            .where(InventoryMovementRecord.reference_id == shared_reference)
        )
    assert count == 2


def _movement_totals(session_factory):
    with session_factory() as session:
        return session.execute(
            select(
                InventoryMovementRecord.store_id,
                InventoryMovementRecord.ingredient_id,
                func.sum(InventoryMovementRecord.quantity_delta),
            ).group_by(
                InventoryMovementRecord.store_id,
                InventoryMovementRecord.ingredient_id,
            )
        ).all()
