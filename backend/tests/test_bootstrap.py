from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal

from backend.app.main import create_app
from backend.app.master_data import load_master_data
from backend.app.snapshot import load_historical_snapshot
from backend.app.state import PurchaseOrderStatus, StoreInitializationStatus
from fastapi.testclient import TestClient


def test_master_seed_and_historical_snapshot_v1_1_load(settings) -> None:
    master_data = load_master_data(settings.master_data_dir)
    snapshot = load_historical_snapshot(settings.snapshot_path)

    assert {store.store_id for store in master_data.stores} == {
        "STORE-001",
        "STORE-002",
    }
    assert snapshot.snapshot_schema_version == "1.1"
    assert snapshot.inventory[0].quantity == Decimal("12345.5")


def test_healthz_bootstraps_snapshot_runtime_state(settings, fixed_now) -> None:
    app = create_app(settings, lambda: fixed_now)

    with TestClient(app) as client:
        assert client.get("/healthz").json() == {
            "status": "ok",
            "runtime_state": "ready",
            "bootstrap_source": "snapshot",
        }

    state = app.state.runtime.state
    assert state.inventory[0].quantity == Decimal("12345.5")
    assert state.inventory_policies[0].target_quantity == Decimal("50000")
    assert state.purchase_orders[0].purchase_order_id == "PO-001"
    assert state.purchase_orders[0].status is PurchaseOrderStatus.ORDERED
    assert state.orders == ()
    assert (
        app.state.runtime.service.initialization_status("STORE-001")
        is StoreInitializationStatus.INITIALIZED
    )
    assert (
        app.state.runtime.service.initialization_status("STORE-002")
        is StoreInitializationStatus.NOT_INITIALIZED
    )


def test_restart_reuses_existing_runtime_and_atomic_write(
    settings, fixed_now, snapshot_path
) -> None:
    first_app = create_app(settings, lambda: fixed_now)
    state_path = settings.runtime_state_path
    assert state_path.exists()
    assert not state_path.with_suffix(".json.tmp").exists()
    first_document = json.loads(state_path.read_text(encoding="utf-8"))

    changed_snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    changed_snapshot["inventory"][0]["quantity"] = "1"
    snapshot_path.write_text(json.dumps(changed_snapshot), encoding="utf-8")
    later = datetime.fromisoformat("2026-08-28T09:00:00+09:00")
    second_app = create_app(settings, lambda: later)

    assert second_app.state.runtime.state.inventory[0].quantity == Decimal("12345.5")
    assert json.loads(state_path.read_text(encoding="utf-8")) == first_document
    assert first_app.state.runtime.state.bootstrapped_at == fixed_now
