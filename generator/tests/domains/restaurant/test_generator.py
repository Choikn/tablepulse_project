import random
from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.domains.restaurant.models import RestaurantMasterData
from app.domains.restaurant.profile import MenuDemandProfile

SEOUL = ZoneInfo("Asia/Seoul")
OCCURRED_AT = datetime(2026, 1, 5, 12, 0, tzinfo=SEOUL)


def create_generator(
    seed: int, weights: dict[str, dict[str, float]]
) -> RestaurantOrderGenerator:
    return RestaurantOrderGenerator(
        master_data=load_restaurant_master_data(),
        menu_demand=MenuDemandProfile(weights),
        rng=random.Random(seed),
        run_id="simulation-001",
    )


def store_weights() -> dict[str, dict[str, float]]:
    return {
        "STORE-001": {
            "MENU-001": 0.35,
            "MENU-002": 0.20,
            "MENU-003": 0.30,
            "MENU-004": 0.15,
            "MENU-005": 0.10,
        },
        "STORE-002": {
            "MENU-001": 0.30,
            "MENU-002": 0.25,
            "MENU-003": 0.45,
            "MENU-004": 999.0,
        },
    }


def test_generator_uses_active_store_menu_price_and_minimal_envelope() -> None:
    event = create_generator(42, store_weights()).generate("STORE-001", OCCURRED_AT)

    assert event.event_type == "order_created"
    assert event.domain == "restaurant"
    assert event.occurred_at == OCCURRED_AT
    assert event.run_id == "simulation-001"
    assert set(event.data) == {
        "order_id",
        "store_id",
        "items",
        "total_amount",
    }
    assert event.data["store_id"] == "STORE-001"
    assert event.data["total_amount"] == sum(
        item["quantity"] * item["unit_price"] for item in event.data["items"]
    )
    assert not hasattr(event, "generated_at")


def test_generator_never_selects_an_inactive_store_menu() -> None:
    generator = create_generator(7, store_weights())

    selected_menu_ids = {
        menu_id
        for _ in range(30)
        for menu_id in [
            item["menu_id"]
            for item in generator.generate("STORE-002", OCCURRED_AT).data["items"]
        ]
    }

    assert "MENU-004" not in selected_menu_ids


def test_generator_is_reproducible_with_same_seed_and_inputs() -> None:
    first = create_generator(42, store_weights()).generate("STORE-001", OCCURRED_AT)
    second = create_generator(42, store_weights()).generate("STORE-001", OCCURRED_AT)

    assert first == second


def test_generator_rejects_store_without_active_menu() -> None:
    master_data = load_restaurant_master_data()
    inactive_master_data = RestaurantMasterData(
        areas=master_data.areas,
        stores=master_data.stores,
        menus=master_data.menus,
        store_menus=tuple(
            replace(store_menu, is_active=False)
            if store_menu.store_id == "STORE-002"
            else store_menu
            for store_menu in master_data.store_menus
        ),
        suppliers=master_data.suppliers,
        ingredients=master_data.ingredients,
        recipe_lines=master_data.recipe_lines,
    )
    generator = RestaurantOrderGenerator(
        inactive_master_data,
        MenuDemandProfile(store_weights()),
        random.Random(42),
        "simulation-001",
    )

    with pytest.raises(ValueError, match="no active menus"):
        generator.generate("STORE-002", OCCURRED_AT)


def test_generator_requires_positive_weight_for_an_active_menu() -> None:
    weights = store_weights()
    weights["STORE-001"] = {
        "MENU-001": 0.0,
        "MENU-002": 0.0,
        "MENU-003": 0.0,
        "MENU-004": 0.0,
        "MENU-005": 0.0,
    }

    with pytest.raises(ValueError, match="no positive demand weight"):
        create_generator(42, weights).generate("STORE-001", OCCURRED_AT)
