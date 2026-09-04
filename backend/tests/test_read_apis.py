from __future__ import annotations

import json
import shutil
from dataclasses import replace
from pathlib import Path

from backend.app.main import create_app
from fastapi.testclient import TestClient


def test_inventory_returns_only_store_runtime_state_in_stable_order(
    settings, fixed_now
) -> None:
    app = create_app(settings, lambda: fixed_now)
    before = settings.runtime_state_path.read_bytes()

    with TestClient(app) as client:
        response = client.get("/stores/STORE-001/inventory")

    assert response.status_code == 200
    assert response.json() == {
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
    assert settings.runtime_state_path.read_bytes() == before


def test_realtime_master_data_is_seed_compatible_and_excludes_operational_state(
    settings, fixed_now
) -> None:
    app = create_app(settings, lambda: fixed_now)

    with TestClient(app) as client:
        response = client.get("/realtime/master-data")

    assert response.status_code == 200
    document = response.json()
    assert set(document) == {
        "areas",
        "stores",
        "menus",
        "store_menus",
        "suppliers",
        "ingredients",
        "recipes",
    }
    assert document["stores"][0]["store_id"] == "STORE-001"
    assert document["suppliers"][0] == {
        "supplier_id": "SUP-001",
        "name": "한빛농산",
        "lead_time_days": 2,
    }
    assert "inventory" not in document


def test_menu_availability_is_one_serving_and_missing_balance_is_unavailable(
    settings, fixed_now
) -> None:
    app = create_app(settings, lambda: fixed_now)

    with TestClient(app) as client:
        response = client.get("/stores/STORE-001/menu-availability")

    assert response.status_code == 200
    menus = response.json()["menus"]
    assert [item["menu_id"] for item in menus] == sorted(
        item["menu_id"] for item in menus
    )
    menu_by_id = {item["menu_id"]: item for item in menus}
    assert menu_by_id["MENU-001"] == {
        "menu_id": "MENU-001",
        "name": "김치찌개",
        "unit_price": 9300,
        "available": True,
    }
    assert menu_by_id["MENU-002"]["available"] is False
    assert menu_by_id["MENU-004"]["available"] is False


def test_inactive_store_menu_is_not_in_sales_catalog(
    settings, fixed_now, tmp_path
) -> None:
    seed_dir = _copy_seed(settings.master_data_dir, tmp_path)
    document_path = seed_dir / "store_menus.json"
    document = json.loads(document_path.read_text(encoding="utf-8"))
    for item in document["store_menus"]:
        if item["store_id"] == "STORE-001" and item["menu_id"] == "MENU-005":
            item["is_active"] = False
    document_path.write_text(json.dumps(document), encoding="utf-8")
    app = create_app(replace(settings, master_data_dir=seed_dir), lambda: fixed_now)

    with TestClient(app) as client:
        response = client.get("/stores/STORE-001/menu-availability")

    assert "MENU-005" not in {item["menu_id"] for item in response.json()["menus"]}


def test_purchase_orders_are_store_scoped_and_wire_ready(settings, fixed_now) -> None:
    app = create_app(settings, lambda: fixed_now)

    with TestClient(app) as client:
        response = client.get("/stores/STORE-001/purchase-orders")

    assert response.status_code == 200
    assert response.json() == {
        "store_id": "STORE-001",
        "purchase_orders": [
            {
                "purchase_order_id": "PO-001",
                "supplier_id": "SUP-001",
                "ingredient_id": "ING-001",
                "ordered_quantity": "5000",
                "unit": "g",
                "ordered_at": "2026-08-26T10:00:00+09:00",
                "expected_at": "2026-08-29T10:00:00+09:00",
                "status": "ORDERED",
                "received_at": None,
            }
        ],
    }


def test_store_validation_maps_consistent_errors(settings, fixed_now, tmp_path) -> None:
    app = create_app(settings, lambda: fixed_now)
    with TestClient(app) as client:
        missing = client.get("/stores/STORE-UNKNOWN/inventory")
        not_initialized = client.get("/stores/STORE-002/inventory")

    assert (missing.status_code, missing.json()["code"]) == (404, "STORE_NOT_FOUND")
    assert (not_initialized.status_code, not_initialized.json()["code"]) == (
        409,
        "STORE_NOT_INITIALIZED",
    )

    seed_dir = _copy_seed(settings.master_data_dir, tmp_path)
    stores_path = seed_dir / "stores.json"
    document = json.loads(stores_path.read_text(encoding="utf-8"))
    document["stores"][0]["is_active"] = False
    stores_path.write_text(json.dumps(document), encoding="utf-8")
    inactive_app = create_app(
        replace(
            settings,
            master_data_dir=seed_dir,
            runtime_state_path=tmp_path / "inactive-runtime.json",
        ),
        lambda: fixed_now,
    )
    with TestClient(inactive_app) as client:
        inactive = client.get("/stores/STORE-001/menu-availability")

    assert (inactive.status_code, inactive.json()["code"]) == (409, "STORE_INACTIVE")


def test_openapi_documents_read_models_and_error_statuses(settings, fixed_now) -> None:
    specification = create_app(settings, lambda: fixed_now).openapi()
    inventory = specification["paths"]["/stores/{store_id}/inventory"]["get"]

    assert inventory["summary"] == "Read current Store inventory"
    assert {"404", "409"} <= set(inventory["responses"])


def _copy_seed(source: Path, temporary_root: Path) -> Path:
    destination = temporary_root / "seed-copy"
    shutil.copytree(source, destination)
    return destination
