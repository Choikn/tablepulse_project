import json
import shutil

import pytest

from app.domains.restaurant.master_data import (
    DEFAULT_SEED_DIR,
    MASTER_DATA_COLLECTION_NAMES,
    load_restaurant_master_data,
    restaurant_master_data_from_document,
)


def test_default_seed_loads_stable_master_data() -> None:
    first = load_restaurant_master_data()
    second = load_restaurant_master_data()

    assert first == second
    assert first.areas[0].area_id == "AREA-001"
    assert first.stores[0].area_id == "AREA-001"
    assert first.stores[1].opened_at.isoformat() == "2026-07-10"
    assert {store.store_id for store in first.stores} == {"STORE-001", "STORE-002"}
    assert {menu.menu_id for menu in first.menus} == {
        "MENU-001",
        "MENU-002",
        "MENU-003",
        "MENU-004",
        "MENU-005",
    }
    assert len(first.recipe_lines) == 18


def test_default_seed_keeps_store_prices_separate_from_shared_menu() -> None:
    master_data = load_restaurant_master_data()
    kimchi_stew = [
        store_menu
        for store_menu in master_data.store_menus
        if store_menu.menu_id == "MENU-001"
    ]

    assert {store_menu.unit_price for store_menu in kimchi_stew} == {9100, 9300}


def test_seed_compatible_reference_document_reuses_master_data_validation() -> None:
    document = {
        name: json.loads((DEFAULT_SEED_DIR / f"{name}.json").read_text())[name]
        for name in MASTER_DATA_COLLECTION_NAMES
    }

    assert restaurant_master_data_from_document(
        document
    ) == load_restaurant_master_data()


def test_loader_reports_missing_seed_file(tmp_path) -> None:
    with pytest.raises(ValueError, match="does not exist"):
        load_restaurant_master_data(tmp_path)


def test_loader_reports_invalid_json(tmp_path) -> None:
    path = tmp_path / "areas.json"
    path.write_text("not-json", encoding="utf-8")

    with pytest.raises(ValueError, match="not valid JSON"):
        load_restaurant_master_data(tmp_path)


def test_loader_reports_invalid_cross_file_reference(tmp_path) -> None:
    shutil.copytree(DEFAULT_SEED_DIR, tmp_path, dirs_exist_ok=True)
    path = tmp_path / "store_menus.json"
    document = json.loads(path.read_text(encoding="utf-8"))
    document["store_menus"][0]["menu_id"] = "MENU-999"
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ValueError, match="unknown menu"):
        load_restaurant_master_data(tmp_path)


def test_loader_preserves_decimal_field_error_context(tmp_path) -> None:
    shutil.copytree(DEFAULT_SEED_DIR, tmp_path, dirs_exist_ok=True)
    path = tmp_path / "recipes.json"
    document = json.loads(path.read_text(encoding="utf-8"))
    document["recipes"][0]["quantity"] = None
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ValueError, match="'quantity' must be a decimal number"):
        load_restaurant_master_data(tmp_path)
