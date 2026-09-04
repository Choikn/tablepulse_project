from datetime import date
from decimal import Decimal

import pytest

from app.domains.restaurant.models import (
    Area,
    CommercialType,
    Ingredient,
    IngredientUnit,
    Menu,
    RecipeLine,
    RestaurantMasterData,
    Store,
    StoreMenu,
    StoreSize,
    Supplier,
)


def valid_master_data(**overrides: object) -> RestaurantMasterData:
    values: dict[str, object] = {
        "areas": (
            Area(
                "AREA-001",
                "서울",
                "강남",
                CommercialType.MIXED,
                1.0,
                1.0,
                1.0,
                1.0,
            ),
        ),
        "stores": (
            Store(
                "STORE-001",
                "강남점",
                "AREA-001",
                StoreSize.MEDIUM,
                50,
                date(2020, 1, 1),
                True,
            ),
        ),
        "menus": (Menu("MENU-001", "김치찌개", "stew"),),
        "store_menus": (StoreMenu("STORE-001", "MENU-001", 9000, True),),
        "suppliers": (Supplier("SUP-001", "한빛농산", 2),),
        "ingredients": (Ingredient("ING-001", "김치", IngredientUnit.GRAM, "SUP-001"),),
        "recipe_lines": (RecipeLine("MENU-001", "ING-001", Decimal("150")),),
    }
    values.update(overrides)
    return RestaurantMasterData(**values)  # type: ignore[arg-type]


def test_store_menu_separates_menu_identity_from_store_sale_configuration() -> None:
    master_data = valid_master_data(
        stores=(
            Store(
                "STORE-001",
                "강남점",
                "AREA-001",
                StoreSize.MEDIUM,
                50,
                date(2020, 1, 1),
                True,
            ),
            Store(
                "STORE-002",
                "홍대점",
                "AREA-001",
                StoreSize.SMALL,
                30,
                date(2025, 1, 1),
                True,
            ),
        ),
        store_menus=(
            StoreMenu("STORE-001", "MENU-001", 9000, True),
            StoreMenu("STORE-002", "MENU-001", 9500, False),
        ),
    )

    assert master_data.menus[0].menu_id == "MENU-001"
    assert master_data.store_menus[1].unit_price == 9500
    assert not master_data.store_menus[1].is_active


def test_master_data_rejects_unknown_store_menu_foreign_key() -> None:
    with pytest.raises(ValueError, match="unknown store"):
        valid_master_data(store_menus=(StoreMenu("STORE-999", "MENU-001", 9000, True),))


def test_master_data_rejects_unknown_store_area_foreign_key() -> None:
    with pytest.raises(ValueError, match="unknown area"):
        valid_master_data(
            stores=(
                Store(
                    "STORE-001",
                    "강남점",
                    "AREA-999",
                    StoreSize.MEDIUM,
                    50,
                    date(2020, 1, 1),
                    True,
                ),
            )
        )


def test_master_data_rejects_unknown_supplier_foreign_key() -> None:
    with pytest.raises(ValueError, match="unknown supplier"):
        valid_master_data(
            ingredients=(Ingredient("ING-001", "김치", IngredientUnit.GRAM, "SUP-999"),)
        )


def test_master_data_rejects_duplicate_recipe_relation() -> None:
    line = RecipeLine("MENU-001", "ING-001", Decimal("150"))

    with pytest.raises(ValueError, match="duplicate RecipeLine"):
        valid_master_data(recipe_lines=(line, line))


def test_master_data_requires_every_menu_to_have_a_recipe() -> None:
    with pytest.raises(ValueError, match="menus without recipe"):
        valid_master_data(recipe_lines=())


def test_recipe_line_and_store_menu_require_positive_values() -> None:
    with pytest.raises(ValueError, match="recipe quantity"):
        RecipeLine("MENU-001", "ING-001", Decimal("0"))
    with pytest.raises(ValueError, match="unit_price"):
        StoreMenu("STORE-001", "MENU-001", 0, True)
