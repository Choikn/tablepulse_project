"""D7-B PostgreSQL Read API integration tests."""

from __future__ import annotations

import json
import os
import shutil
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pytest
from backend.app.db_models import InventoryRecord, PurchaseOrderRecord
from backend.app.main import BackendSettings, PersistenceBackend, create_app
from backend.app.master_data import load_master_data
from backend.app.postgres_bootstrap import bootstrap_postgres_from_snapshot
from backend.app.snapshot import load_historical_snapshot
from fastapi.testclient import TestClient
from sqlalchemy import delete

pytestmark = pytest.mark.postgres


def test_postgres_inventory_read_and_store_status_mapping(
    postgres_session_factory, settings, fixed_now, tmp_path
) -> None:
    postgres_settings = _bootstrap_settings(
        postgres_session_factory, settings, fixed_now
    )
    app = create_app(postgres_settings, lambda: fixed_now)
    with TestClient(app) as client:
        inventory = client.get("/stores/STORE-001/inventory")
        missing = client.get("/stores/STORE-UNKNOWN/inventory")
        not_initialized = client.get("/stores/STORE-002/inventory")

    assert inventory.status_code == 200
    assert inventory.json() == {
        "store_id": "STORE-001",
        "items": [
            {
                "ingredient_id": "ING-001",
                "ingredient_name": "김치",
                "quantity": "12345.5",
                "unit": "g",
            },
            {
                "ingredient_id": "ING-002",
                "ingredient_name": "돼지고기",
                "quantity": "1000",
                "unit": "g",
            },
            {
                "ingredient_id": "ING-003",
                "ingredient_name": "두부",
                "quantity": "1000",
                "unit": "g",
            },
            {
                "ingredient_id": "ING-004",
                "ingredient_name": "대파",
                "quantity": "1000",
                "unit": "g",
            },
        ],
    }
    assert (missing.status_code, missing.json()["code"]) == (404, "STORE_NOT_FOUND")
    assert (not_initialized.status_code, not_initialized.json()["code"]) == (
        409,
        "STORE_NOT_INITIALIZED",
    )

    inactive_seed = _copy_seed(settings.master_data_dir, tmp_path)
    stores_path = inactive_seed / "stores.json"
    stores = json.loads(stores_path.read_text(encoding="utf-8"))
    stores["stores"][0]["is_active"] = False
    stores_path.write_text(json.dumps(stores), encoding="utf-8")
    inactive_settings = _bootstrap_settings(
        postgres_session_factory,
        replace(settings, master_data_dir=inactive_seed),
        fixed_now,
    )
    inactive_app = create_app(inactive_settings, lambda: fixed_now)
    with TestClient(inactive_app) as client:
        inactive = client.get("/stores/STORE-001/inventory")
    assert (inactive.status_code, inactive.json()["code"]) == (409, "STORE_INACTIVE")


def test_postgres_runtime_loads_stable_master_from_database(
    postgres_session_factory, settings, fixed_now, monkeypatch
) -> None:
    postgres_settings = _bootstrap_settings(
        postgres_session_factory, settings, fixed_now
    )

    def fail_if_seed_master_is_used(*args, **kwargs):
        del args, kwargs
        raise AssertionError("PostgreSQL runtime must not load Stable Master JSON")

    monkeypatch.setattr(
        "backend.app.main.load_master_data", fail_if_seed_master_is_used
    )
    app = create_app(
        replace(postgres_settings, master_data_dir=Path("/seed-must-not-be-read")),
        lambda: fixed_now,
    )
    with TestClient(app) as client:
        response = client.get("/realtime/master-data")

    assert response.status_code == 200
    assert response.json()["suppliers"][0]["lead_time_days"] == 2
    assert {
        supplier.supplier_id: supplier.lead_time_days
        for supplier in app.state.runtime.master_data.suppliers
    } == {"SUP-001": 2, "SUP-002": 3, "SUP-003": 1}


def test_postgres_menu_availability_uses_projection_and_master_catalog(
    postgres_session_factory, settings, fixed_now, tmp_path
) -> None:
    inactive_menu_seed = _copy_seed(settings.master_data_dir, tmp_path)
    store_menus_path = inactive_menu_seed / "store_menus.json"
    store_menus = json.loads(store_menus_path.read_text(encoding="utf-8"))
    for item in store_menus["store_menus"]:
        if item["store_id"] == "STORE-001" and item["menu_id"] == "MENU-005":
            item["is_active"] = False
    store_menus_path.write_text(json.dumps(store_menus), encoding="utf-8")
    postgres_settings = _bootstrap_settings(
        postgres_session_factory,
        replace(settings, master_data_dir=inactive_menu_seed),
        fixed_now,
    )
    app = create_app(postgres_settings, lambda: fixed_now)

    with TestClient(app) as client:
        response = client.get("/stores/STORE-001/menu-availability")
    assert response.status_code == 200
    menus = {item["menu_id"]: item for item in response.json()["menus"]}
    assert list(menus) == sorted(menus)
    assert menus["MENU-001"]["available"] is True
    assert menus["MENU-002"]["available"] is False
    assert "MENU-005" not in menus

    with postgres_session_factory.begin() as session:
        session.execute(
            delete(InventoryRecord).where(
                InventoryRecord.store_id == "STORE-001",
                InventoryRecord.ingredient_id == "ING-004",
            )
        )
    with TestClient(app) as client:
        missing_balance = client.get("/stores/STORE-001/menu-availability")
    assert {
        item["menu_id"]: item["available"] for item in missing_balance.json()["menus"]
    }["MENU-001"] is False


def test_postgres_purchase_order_read_and_health(
    postgres_session_factory, settings, fixed_now
) -> None:
    postgres_settings = _bootstrap_settings(
        postgres_session_factory, settings, fixed_now
    )
    with postgres_session_factory.begin() as session:
        session.add(
            PurchaseOrderRecord(
                purchase_order_id="PO-EARLY-RECEIVED",
                store_id="STORE-001",
                supplier_id="SUP-001",
                ingredient_id="ING-002",
                ordered_quantity=200,
                unit="g",
                ordered_at=datetime.fromisoformat("2026-08-20T10:00:00+09:00"),
                expected_at=datetime.fromisoformat("2026-08-21T10:00:00+09:00"),
                run_id="postgres-test",
                status="RECEIVED",
                received_at=datetime.fromisoformat("2026-08-21T09:00:00+09:00"),
            )
        )
    app = create_app(postgres_settings, lambda: fixed_now)

    with TestClient(app) as client:
        health = client.get("/healthz")
        purchase_orders = client.get("/stores/STORE-001/purchase-orders")

    assert health.json() == {
        "status": "ok",
        "runtime_state": "ready",
        "bootstrap_source": "postgres",
    }
    assert purchase_orders.status_code == 200
    assert [
        item["purchase_order_id"] for item in purchase_orders.json()["purchase_orders"]
    ] == [
        "PO-EARLY-RECEIVED",
        "PO-001",
    ]


def test_postgres_health_is_not_ready_without_bootstrap_marker(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = create_app(_postgres_settings(settings), lambda: fixed_now)
    with TestClient(app) as client:
        response = client.get("/healthz")
    assert (response.status_code, response.json()["code"]) == (
        503,
        "POSTGRES_NOT_READY",
    )


def _bootstrap_settings(
    postgres_session_factory, settings, fixed_now
) -> BackendSettings:
    master_data = load_master_data(settings.master_data_dir)
    snapshot = load_historical_snapshot(settings.snapshot_path)
    with postgres_session_factory() as session:
        bootstrap_postgres_from_snapshot(
            session, master_data, snapshot, lambda: fixed_now
        )
    return _postgres_settings(settings)


def _postgres_settings(settings: BackendSettings) -> BackendSettings:
    database_url = os.environ["TEST_DATABASE_URL"]
    return replace(
        settings,
        persistence_backend=PersistenceBackend.POSTGRES,
        database_url=database_url,
    )


def _copy_seed(source: Path, temporary_root: Path) -> Path:
    destination = temporary_root / "seed-copy"
    shutil.copytree(source, destination)
    return destination
