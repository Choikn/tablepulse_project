import json
from decimal import Decimal

import pytest

from app.domains.restaurant.inventory import (
    InitialInventoryItem,
    InsufficientInventoryError,
    InventoryRequirement,
    InventoryState,
    load_initial_inventory,
)
from app.domains.restaurant.master_data import load_restaurant_master_data


def create_inventory_state() -> InventoryState:
    master_data = load_restaurant_master_data()
    return InventoryState.from_initial_inventory(master_data, load_initial_inventory())


def test_initial_inventory_covers_active_store_menu_recipe_requirements() -> None:
    inventory = create_inventory_state()

    assert inventory.balance_for("STORE-001", "ING-009").quantity == Decimal("60000")
    assert inventory.balance_for("STORE-002", "ING-006").quantity == Decimal("24000")
    with pytest.raises(ValueError, match="does not exist"):
        inventory.balance_for("STORE-002", "ING-009")


def test_initial_inventory_requires_recipe_ingredients_for_active_store_menus() -> None:
    master_data = load_restaurant_master_data()
    initial_items = tuple(
        item
        for item in load_initial_inventory()
        if not (item.store_id == "STORE-001" and item.ingredient_id == "ING-001")
    )

    with pytest.raises(ValueError, match="missing recipe ingredients"):
        InventoryState.from_initial_inventory(master_data, initial_items)


def test_inventory_is_independent_per_store_for_the_same_ingredient() -> None:
    inventory = create_inventory_state()

    inventory.consume((InventoryRequirement("STORE-001", "ING-001", Decimal("300")),))

    assert inventory.balance_for("STORE-001", "ING-001").quantity == Decimal("49700")
    assert inventory.balance_for("STORE-002", "ING-001").quantity == Decimal("40000")


def test_inventory_shortage_does_not_partially_mutate_state() -> None:
    inventory = create_inventory_state()
    original_kimchi = inventory.balance_for("STORE-001", "ING-001")
    original_pork = inventory.balance_for("STORE-001", "ING-002")

    with pytest.raises(InsufficientInventoryError, match="insufficient inventory"):
        inventory.consume(
            (
                InventoryRequirement("STORE-001", "ING-001", Decimal("300")),
                InventoryRequirement("STORE-001", "ING-002", Decimal("999999")),
            )
        )

    assert inventory.balance_for("STORE-001", "ING-001") == original_kimchi
    assert inventory.balance_for("STORE-001", "ING-002") == original_pork


def test_initial_inventory_rejects_unknown_master_data_reference() -> None:
    master_data = load_restaurant_master_data()
    initial_items = load_initial_inventory() + (
        InitialInventoryItem("STORE-001", "ING-999", Decimal("1")),
    )

    with pytest.raises(ValueError, match="unknown ingredient"):
        InventoryState.from_initial_inventory(master_data, initial_items)


def test_initial_inventory_loader_preserves_field_error_context(tmp_path) -> None:
    path = tmp_path / "initial_inventory.json"
    path.write_text(
        json.dumps(
            {
                "initial_inventory": [
                    {"store_id": None, "ingredient_id": "ING-001", "quantity": "1"}
                ]
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="'store_id' must be a non-empty string"):
        load_initial_inventory(path)
