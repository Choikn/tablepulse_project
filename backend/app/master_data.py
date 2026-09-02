"""Read-only Backend loader for the Generator's Restaurant seed JSON format."""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from backend.app.db_models import (
    AreaRecord,
    IngredientRecord,
    MenuRecord,
    RecipeRecord,
    StoreMenuRecord,
    StoreRecord,
    SupplierRecord,
)
from sqlalchemy import select
from sqlalchemy.orm import Session


@dataclass(frozen=True, slots=True)
class Store:
    store_id: str
    name: str
    area_id: str
    store_size: str
    seat_count: int
    opened_at: str
    is_active: bool


@dataclass(frozen=True, slots=True)
class Menu:
    menu_id: str
    name: str
    category: str


@dataclass(frozen=True, slots=True)
class StoreMenu:
    store_id: str
    menu_id: str
    unit_price: int
    is_active: bool


@dataclass(frozen=True, slots=True)
class Ingredient:
    ingredient_id: str
    name: str
    unit: str
    supplier_id: str


@dataclass(frozen=True, slots=True)
class RecipeLine:
    menu_id: str
    ingredient_id: str
    quantity: Decimal


@dataclass(frozen=True, slots=True)
class SupplierLeadTime:
    supplier_id: str
    lead_time_days: int


@dataclass(frozen=True, slots=True)
class BackendMasterData:
    areas: tuple[dict[str, object], ...]
    stores: tuple[Store, ...]
    menus: tuple[Menu, ...]
    store_menus: tuple[StoreMenu, ...]
    ingredients: tuple[Ingredient, ...]
    recipes: tuple[RecipeLine, ...]
    suppliers: tuple[dict[str, object], ...]
    supplier_lead_times: tuple[SupplierLeadTime, ...]


def load_master_data(seed_dir: Path) -> BackendMasterData:
    """Load immutable Generator seed data without importing Generator code."""
    areas = tuple(_records(seed_dir, "areas"))
    suppliers = tuple(_records(seed_dir, "suppliers"))
    stores = tuple(
        Store(
            _string(item, "store_id"),
            _string(item, "name"),
            _string(item, "area_id"),
            _string(item, "store_size"),
            _positive_int(item, "seat_count"),
            _string(item, "opened_at"),
            _bool(item, "is_active"),
        )
        for item in _records(seed_dir, "stores")
    )
    menus = tuple(
        Menu(_string(item, "menu_id"), _string(item, "name"), _string(item, "category"))
        for item in _records(seed_dir, "menus")
    )
    store_menus = tuple(
        StoreMenu(
            _string(item, "store_id"),
            _string(item, "menu_id"),
            _positive_int(item, "unit_price"),
            _bool(item, "is_active"),
        )
        for item in _records(seed_dir, "store_menus")
    )
    ingredients = tuple(
        Ingredient(
            _string(item, "ingredient_id"),
            _string(item, "name"),
            _string(item, "unit"),
            _string(item, "supplier_id"),
        )
        for item in _records(seed_dir, "ingredients")
    )
    recipes = tuple(
        RecipeLine(
            _string(item, "menu_id"),
            _string(item, "ingredient_id"),
            _decimal(item, "quantity"),
        )
        for item in _records(seed_dir, "recipes")
    )
    lead_times = tuple(
        SupplierLeadTime(
            _string(item, "supplier_id"),
            _non_negative_int(item, "lead_time_days"),
        )
        for item in _records(seed_dir, "supplier_lead_times")
    )
    _validate(
        areas,
        suppliers,
        stores,
        menus,
        store_menus,
        ingredients,
        recipes,
        lead_times,
    )
    return BackendMasterData(
        areas, stores, menus, store_menus, ingredients, recipes, suppliers, lead_times
    )


def load_supplier_lead_times(seed_dir: Path) -> tuple[SupplierLeadTime, ...]:
    """Load the policy input intentionally kept outside PostgreSQL Master Data."""
    return tuple(
        SupplierLeadTime(
            _string(item, "supplier_id"),
            _non_negative_int(item, "lead_time_days"),
        )
        for item in _records(seed_dir, "supplier_lead_times")
    )


def load_master_data_from_postgres(
    session: Session, supplier_lead_times: tuple[SupplierLeadTime, ...]
) -> BackendMasterData:
    """Build the existing domain representation from persisted Stable Master Data."""
    areas = tuple(
        {
            "area_id": row.area_id,
            "region": row.region,
            "district": row.district,
            "commercial_type": row.commercial_type,
            "weekday_demand_index": row.weekday_demand_index,
            "weekend_demand_index": row.weekend_demand_index,
            "lunch_demand_index": row.lunch_demand_index,
            "dinner_demand_index": row.dinner_demand_index,
        }
        for row in session.scalars(select(AreaRecord).order_by(AreaRecord.area_id))
    )
    suppliers = tuple(
        {"supplier_id": row.supplier_id, "name": row.name}
        for row in session.scalars(
            select(SupplierRecord).order_by(SupplierRecord.supplier_id)
        )
    )
    stores = tuple(
        Store(
            row.store_id,
            row.name,
            row.area_id,
            row.store_size,
            row.seat_count,
            row.opened_at.isoformat(),
            row.is_active,
        )
        for row in session.scalars(select(StoreRecord).order_by(StoreRecord.store_id))
    )
    menus = tuple(
        Menu(row.menu_id, row.name, row.category)
        for row in session.scalars(select(MenuRecord).order_by(MenuRecord.menu_id))
    )
    store_menus = tuple(
        StoreMenu(row.store_id, row.menu_id, row.unit_price, row.is_active)
        for row in session.scalars(
            select(StoreMenuRecord).order_by(
                StoreMenuRecord.store_id, StoreMenuRecord.menu_id
            )
        )
    )
    ingredients = tuple(
        Ingredient(row.ingredient_id, row.name, row.unit, row.supplier_id)
        for row in session.scalars(
            select(IngredientRecord).order_by(IngredientRecord.ingredient_id)
        )
    )
    recipes = tuple(
        RecipeLine(row.menu_id, row.ingredient_id, row.quantity)
        for row in session.scalars(
            select(RecipeRecord).order_by(
                RecipeRecord.menu_id, RecipeRecord.ingredient_id
            )
        )
    )
    # Before bootstrap the PostgreSQL schema is intentionally empty so /healthz can
    # report the existing NOT_READY state without falling back to seed JSON.
    if areas or suppliers or stores or menus or store_menus or ingredients or recipes:
        _validate(
            areas,
            suppliers,
            stores,
            menus,
            store_menus,
            ingredients,
            recipes,
            supplier_lead_times,
        )
    return BackendMasterData(
        areas,
        stores,
        menus,
        store_menus,
        ingredients,
        recipes,
        suppliers,
        supplier_lead_times,
    )


def _records(directory: Path, name: str) -> list[dict[str, Any]]:
    path = directory / f"{name}.json"
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as error:
        raise ValueError(f"master-data seed file does not exist: {path}") from error
    except json.JSONDecodeError as error:
        raise ValueError(f"master-data seed file is not valid JSON: {path}") from error
    records = document.get(name)
    if not isinstance(records, list) or not all(
        isinstance(item, dict) for item in records
    ):
        raise ValueError(f"master-data seed file must contain a '{name}' record list")
    return records


def _validate(
    areas: tuple[dict[str, object], ...],
    suppliers: tuple[dict[str, object], ...],
    stores: tuple[Store, ...],
    menus: tuple[Menu, ...],
    store_menus: tuple[StoreMenu, ...],
    ingredients: tuple[Ingredient, ...],
    recipes: tuple[RecipeLine, ...],
    lead_times: tuple[SupplierLeadTime, ...],
) -> None:
    area_ids = {_string(item, "area_id") for item in areas}
    supplier_ids = {_string(item, "supplier_id") for item in suppliers}
    _unique((item.store_id for item in stores), "store_id")
    _unique((item.menu_id for item in menus), "menu_id")
    _unique((item.ingredient_id for item in ingredients), "ingredient_id")
    if any(item.area_id not in area_ids for item in stores):
        raise ValueError("Store references unknown area")
    menu_ids = {item.menu_id for item in menus}
    store_ids = {item.store_id for item in stores}
    if any(
        item.store_id not in store_ids or item.menu_id not in menu_ids
        for item in store_menus
    ):
        raise ValueError("StoreMenu has an unknown reference")
    ingredient_ids = {item.ingredient_id for item in ingredients}
    if any(item.supplier_id not in supplier_ids for item in ingredients):
        raise ValueError("Ingredient references unknown supplier")
    if any(
        item.menu_id not in menu_ids or item.ingredient_id not in ingredient_ids
        for item in recipes
    ):
        raise ValueError("Recipe references unknown master data")
    if {item.supplier_id for item in lead_times} != supplier_ids:
        raise ValueError("supplier lead times mismatch suppliers")


def _unique(values: object, name: str) -> None:
    materialized = tuple(values)  # type: ignore[arg-type]
    if len(materialized) != len(set(materialized)):
        raise ValueError(f"duplicate {name}")


def _string(record: dict[str, Any], name: str) -> str:
    value = record.get(name)
    if not isinstance(value, str) or not value:
        raise ValueError(f"'{name}' must be a non-empty string")
    return value


def _bool(record: dict[str, Any], name: str) -> bool:
    value = record.get(name)
    if not isinstance(value, bool):
        raise ValueError(f"'{name}' must be a boolean")
    return value


def _positive_int(record: dict[str, Any], name: str) -> int:
    value = record.get(name)
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"'{name}' must be a positive integer")
    return value


def _non_negative_int(record: dict[str, Any], name: str) -> int:
    value = record.get(name)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"'{name}' must be a non-negative integer")
    return value


def _decimal(record: dict[str, Any], name: str) -> Decimal:
    try:
        return Decimal(str(record[name]))
    except (KeyError, InvalidOperation, ValueError) as error:
        raise ValueError(f"'{name}' must be a decimal") from error
