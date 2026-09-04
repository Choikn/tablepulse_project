"""Stable restaurant master-data models."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum


class IngredientUnit(StrEnum):
    """Units used by recipe quantities and ingredients."""

    GRAM = "g"
    MILLILITER = "ml"
    EACH = "each"


class StoreSize(StrEnum):
    """Relative physical size used for synthetic operational sizing."""

    SMALL = "small"
    MEDIUM = "medium"
    LARGE = "large"


class CommercialType(StrEnum):
    """Minimal stable commercial-area taxonomy."""

    OFFICE_COMMERCIAL = "office_commercial"
    RESIDENTIAL = "residential"
    MIXED = "mixed"
    UNIVERSITY = "university"
    TOURIST = "tourist"


@dataclass(frozen=True, slots=True)
class Area:
    """Stable area identity plus replaceable synthetic demand baseline features."""

    area_id: str
    region: str
    district: str
    commercial_type: CommercialType
    weekday_demand_index: float
    weekend_demand_index: float
    lunch_demand_index: float
    dinner_demand_index: float

    def __post_init__(self) -> None:
        if not self.area_id or not self.region or not self.district:
            msg = "area identity fields must not be empty"
            raise ValueError(msg)
        if any(
            index <= 0
            for index in (
                self.weekday_demand_index,
                self.weekend_demand_index,
                self.lunch_demand_index,
                self.dinner_demand_index,
            )
        ):
            msg = "synthetic area demand baseline indices must be positive"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class Store:
    store_id: str
    name: str
    area_id: str
    store_size: StoreSize
    seat_count: int
    opened_at: date
    is_active: bool

    def __post_init__(self) -> None:
        if not self.store_id or not self.name or not self.area_id:
            msg = "store identity fields must not be empty"
            raise ValueError(msg)
        if self.seat_count <= 0:
            msg = "store seat_count must be positive"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class Menu:
    """A menu definition shared by one or more stores."""

    menu_id: str
    name: str
    category: str


@dataclass(frozen=True, slots=True)
class StoreMenu:
    """A store's sale configuration for a shared menu."""

    store_id: str
    menu_id: str
    unit_price: int
    is_active: bool

    def __post_init__(self) -> None:
        if self.unit_price <= 0:
            msg = "unit_price must be positive"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class Supplier:
    supplier_id: str
    name: str
    lead_time_days: int

    def __post_init__(self) -> None:
        if self.lead_time_days < 0:
            msg = "supplier lead_time_days must be non-negative"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class Ingredient:
    ingredient_id: str
    name: str
    unit: IngredientUnit
    supplier_id: str


@dataclass(frozen=True, slots=True)
class RecipeLine:
    """One ingredient requirement for one serving of a menu."""

    menu_id: str
    ingredient_id: str
    quantity: Decimal

    def __post_init__(self) -> None:
        if self.quantity <= Decimal("0"):
            msg = "recipe quantity must be positive"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class RestaurantMasterData:
    """Validated master data used by both historical and realtime modes."""

    areas: tuple[Area, ...]
    stores: tuple[Store, ...]
    menus: tuple[Menu, ...]
    store_menus: tuple[StoreMenu, ...]
    suppliers: tuple[Supplier, ...]
    ingredients: tuple[Ingredient, ...]
    recipe_lines: tuple[RecipeLine, ...]

    def __post_init__(self) -> None:
        _validate_unique_ids(self.areas, "area_id")
        _validate_unique_ids(self.stores, "store_id")
        _validate_unique_ids(self.menus, "menu_id")
        _validate_unique_ids(self.suppliers, "supplier_id")
        _validate_unique_ids(self.ingredients, "ingredient_id")

        area_ids = {area.area_id for area in self.areas}
        store_ids = {store.store_id for store in self.stores}
        menu_ids = {menu.menu_id for menu in self.menus}
        supplier_ids = {supplier.supplier_id for supplier in self.suppliers}
        ingredient_ids = {ingredient.ingredient_id for ingredient in self.ingredients}

        _validate_stores(self.stores, area_ids)
        _validate_store_menus(self.store_menus, store_ids, menu_ids)
        _validate_ingredients(self.ingredients, supplier_ids)
        _validate_recipe_lines(self.recipe_lines, menu_ids, ingredient_ids)

        recipe_menu_ids = {line.menu_id for line in self.recipe_lines}
        missing_recipes = menu_ids - recipe_menu_ids
        if missing_recipes:
            msg = f"menus without recipe lines: {sorted(missing_recipes)}"
            raise ValueError(msg)


def _validate_unique_ids(items: tuple[object, ...], field_name: str) -> None:
    values = [getattr(item, field_name) for item in items]
    if len(values) != len(set(values)):
        msg = f"duplicate {field_name} values are not allowed"
        raise ValueError(msg)


def _validate_store_menus(
    store_menus: tuple[StoreMenu, ...], store_ids: set[str], menu_ids: set[str]
) -> None:
    pairs: set[tuple[str, str]] = set()
    for store_menu in store_menus:
        if store_menu.store_id not in store_ids:
            msg = f"StoreMenu references unknown store: {store_menu.store_id}"
            raise ValueError(msg)
        if store_menu.menu_id not in menu_ids:
            msg = f"StoreMenu references unknown menu: {store_menu.menu_id}"
            raise ValueError(msg)
        pair = (store_menu.store_id, store_menu.menu_id)
        if pair in pairs:
            msg = f"duplicate StoreMenu relation: {pair}"
            raise ValueError(msg)
        pairs.add(pair)


def _validate_stores(stores: tuple[Store, ...], area_ids: set[str]) -> None:
    for store in stores:
        if store.area_id not in area_ids:
            msg = f"Store references unknown area: {store.area_id}"
            raise ValueError(msg)


def _validate_ingredients(
    ingredients: tuple[Ingredient, ...], supplier_ids: set[str]
) -> None:
    for ingredient in ingredients:
        if ingredient.supplier_id not in supplier_ids:
            msg = f"Ingredient references unknown supplier: {ingredient.supplier_id}"
            raise ValueError(msg)


def _validate_recipe_lines(
    recipe_lines: tuple[RecipeLine, ...],
    menu_ids: set[str],
    ingredient_ids: set[str],
) -> None:
    pairs: set[tuple[str, str]] = set()
    for line in recipe_lines:
        if line.menu_id not in menu_ids:
            msg = f"RecipeLine references unknown menu: {line.menu_id}"
            raise ValueError(msg)
        if line.ingredient_id not in ingredient_ids:
            msg = f"RecipeLine references unknown ingredient: {line.ingredient_id}"
            raise ValueError(msg)
        pair = (line.menu_id, line.ingredient_id)
        if pair in pairs:
            msg = f"duplicate RecipeLine relation: {pair}"
            raise ValueError(msg)
        pairs.add(pair)
