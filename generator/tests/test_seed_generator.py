from collections.abc import Iterable
from datetime import timedelta
from statistics import mean

from app.domains.restaurant.inventory import (
    InitialInventoryItem,
    InventoryState,
    load_initial_inventory,
)
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.domains.restaurant.models import RestaurantMasterData
from app.domains.restaurant.procurement import (
    ReorderPolicy,
    load_reorder_policies,
    load_supplier_lead_time_policies,
)
from scripts.generate_restaurant_seeds import DEFAULT_AS_OF, generate_restaurant_seeds

SEED_FILE_NAMES = (
    "areas.json",
    "stores.json",
    "menus.json",
    "store_menus.json",
    "ingredients.json",
    "recipes.json",
    "suppliers.json",
    "initial_inventory.json",
    "reorder_policies.json",
    "supplier_lead_times.json",
)


def test_generator_is_byte_stable_for_same_seed_and_options(tmp_path) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"

    generate_restaurant_seeds(10, 42, first)
    generate_restaurant_seeds(10, 42, second)

    assert {name: (first / name).read_bytes() for name in SEED_FILE_NAMES} == {
        name: (second / name).read_bytes() for name in SEED_FILE_NAMES
    }


def test_generator_creates_shared_areas_sequential_stores_and_recent_openings(
    tmp_path,
) -> None:
    output = tmp_path / "hundred-stores"
    generate_restaurant_seeds(100, 42, output)

    master_data = load_restaurant_master_data(output)

    assert [store.store_id for store in master_data.stores] == [
        f"STORE-{index:03d}" for index in range(1, 101)
    ]
    assert 1 < len(master_data.areas) < len(master_data.stores)
    assert len({store.area_id for store in master_data.stores}) == len(
        master_data.areas
    )
    assert any(
        store.opened_at >= DEFAULT_AS_OF - timedelta(days=90)
        for store in master_data.stores
    )


def test_generator_output_loads_and_operational_rows_match_active_menu_boms(
    tmp_path,
) -> None:
    output = tmp_path / "ten-stores"
    generate_restaurant_seeds(10, 42, output)

    master_data = load_restaurant_master_data(output)
    inventory_items = load_initial_inventory(output / "initial_inventory.json")
    reorder_policies = load_reorder_policies(output / "reorder_policies.json")
    lead_times = load_supplier_lead_time_policies(output / "supplier_lead_times.json")
    InventoryState.from_initial_inventory(master_data, inventory_items)

    assert {policy.supplier_id for policy in lead_times} == {
        supplier.supplier_id for supplier in master_data.suppliers
    }
    assert _store_ingredient_pairs(inventory_items) == _store_ingredient_pairs(
        reorder_policies
    )
    assert _store_ingredient_pairs(inventory_items) == _required_ingredient_pairs(
        master_data
    )


def test_store_size_and_area_baselines_influence_generated_operational_values(
    tmp_path,
) -> None:
    output = tmp_path / "hundred-stores"
    generate_restaurant_seeds(100, 42, output)
    master_data = load_restaurant_master_data(output)
    policies = load_reorder_policies(output / "reorder_policies.json")
    target_by_store = {
        policy.store_id: policy.target_quantity
        for policy in policies
        if policy.ingredient_id == "ING-001"
    }
    stores_by_size = {
        size: [
            target_by_store[store.store_id]
            for store in master_data.stores
            if store.store_size.value == size
        ]
        for size in ("small", "medium", "large")
    }
    medium_targets_by_area = {
        store.area_id: target_by_store[store.store_id]
        for store in master_data.stores
        if store.store_size.value == "medium"
    }
    area_baseline_values = {area.weekday_demand_index for area in master_data.areas}

    assert mean(stores_by_size["small"]) < mean(stores_by_size["medium"])
    assert mean(stores_by_size["medium"]) < mean(stores_by_size["large"])
    assert len(area_baseline_values) > 1
    assert len(set(medium_targets_by_area.values())) > 1


def _store_ingredient_pairs(
    items: Iterable[InitialInventoryItem | ReorderPolicy],
) -> set[tuple[str, str]]:
    return {(item.store_id, item.ingredient_id) for item in items}


def _required_ingredient_pairs(
    master_data: RestaurantMasterData,
) -> set[tuple[str, str]]:
    recipe_ingredients_by_menu: dict[str, set[str]] = {}
    for recipe_line in master_data.recipe_lines:
        recipe_ingredients_by_menu.setdefault(recipe_line.menu_id, set()).add(
            recipe_line.ingredient_id
        )
    return {
        (store.store_id, ingredient_id)
        for store in master_data.stores
        for store_menu in master_data.store_menus
        if store_menu.store_id == store.store_id and store_menu.is_active
        for ingredient_id in recipe_ingredients_by_menu[store_menu.menu_id]
    }
