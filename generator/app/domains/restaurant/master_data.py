"""File-based loader for restaurant master data."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Any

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
from app.domains.restaurant.record_values import decimal_value, required_string

DEFAULT_SEED_DIR = Path(__file__).resolve().parents[3] / "seeds" / "restaurant"
MASTER_DATA_COLLECTION_NAMES = (
    "areas",
    "stores",
    "menus",
    "store_menus",
    "suppliers",
    "ingredients",
    "recipes",
)


def load_restaurant_master_data(
    seed_dir: Path | None = None,
) -> RestaurantMasterData:
    """Load and validate stable restaurant master data from seed files."""
    directory = DEFAULT_SEED_DIR if seed_dir is None else seed_dir
    return restaurant_master_data_from_document(
        {name: _load_records(directory, name) for name in MASTER_DATA_COLLECTION_NAMES}
    )


def restaurant_master_data_from_document(
    document: Mapping[str, object],
) -> RestaurantMasterData:
    """Parse the seed-compatible Backend reference payload into domain Master Data."""
    areas = tuple(
        _area_from_record(record)
        for record in _records_from_document(document, "areas")
    )
    stores = tuple(
        _store_from_record(record)
        for record in _records_from_document(document, "stores")
    )
    menus = tuple(
        Menu(**record) for record in _records_from_document(document, "menus")
    )
    store_menus = tuple(
        StoreMenu(**record)
        for record in _records_from_document(document, "store_menus")
    )
    suppliers = tuple(
        Supplier(**record) for record in _records_from_document(document, "suppliers")
    )
    ingredients = tuple(
        _ingredient_from_record(record)
        for record in _records_from_document(document, "ingredients")
    )
    recipe_lines = tuple(
        _recipe_line_from_record(record)
        for record in _records_from_document(document, "recipes")
    )

    return RestaurantMasterData(
        areas=areas,
        stores=stores,
        menus=menus,
        store_menus=store_menus,
        suppliers=suppliers,
        ingredients=ingredients,
        recipe_lines=recipe_lines,
    )


def _area_from_record(record: dict[str, Any]) -> Area:
    return Area(
        area_id=required_string(record, "area_id"),
        region=required_string(record, "region"),
        district=required_string(record, "district"),
        commercial_type=_commercial_type(record),
        weekday_demand_index=_positive_float(record, "weekday_demand_index"),
        weekend_demand_index=_positive_float(record, "weekend_demand_index"),
        lunch_demand_index=_positive_float(record, "lunch_demand_index"),
        dinner_demand_index=_positive_float(record, "dinner_demand_index"),
    )


def _store_from_record(record: dict[str, Any]) -> Store:
    return Store(
        store_id=required_string(record, "store_id"),
        name=required_string(record, "name"),
        area_id=required_string(record, "area_id"),
        store_size=_store_size(record),
        seat_count=_positive_int(record, "seat_count"),
        opened_at=_date_value(record, "opened_at"),
        is_active=_bool_value(record, "is_active"),
    )


def _load_records(directory: Path, name: str) -> list[dict[str, Any]]:
    path = directory / f"{name}.json"
    try:
        with path.open(encoding="utf-8") as seed_file:
            document = json.load(seed_file)
    except FileNotFoundError as error:
        msg = f"master-data seed file does not exist: {path}"
        raise ValueError(msg) from error
    except json.JSONDecodeError as error:
        msg = f"master-data seed file is not valid JSON: {path}"
        raise ValueError(msg) from error

    return _records_from_document(document, name, context=str(path))


def _records_from_document(
    document: Mapping[str, object], name: str, *, context: str = "reference payload"
) -> list[dict[str, Any]]:
    records = document.get(name)
    if not isinstance(records, list) or not all(
        isinstance(record, dict) for record in records
    ):
        msg = f"master-data document must contain a '{name}' record list: {context}"
        raise ValueError(msg)
    return records


def _ingredient_from_record(record: dict[str, Any]) -> Ingredient:
    return Ingredient(
        ingredient_id=required_string(record, "ingredient_id"),
        name=required_string(record, "name"),
        unit=_ingredient_unit(record),
        supplier_id=required_string(record, "supplier_id"),
    )


def _recipe_line_from_record(record: dict[str, Any]) -> RecipeLine:
    return RecipeLine(
        menu_id=required_string(record, "menu_id"),
        ingredient_id=required_string(record, "ingredient_id"),
        quantity=decimal_value(record, "quantity"),
    )


def _ingredient_unit(record: dict[str, Any]) -> IngredientUnit:
    try:
        return IngredientUnit(required_string(record, "unit"))
    except ValueError as error:
        msg = "ingredient unit must be one of: g, ml, each"
        raise ValueError(msg) from error


def _commercial_type(record: dict[str, Any]) -> CommercialType:
    try:
        return CommercialType(required_string(record, "commercial_type"))
    except ValueError as error:
        msg = "commercial_type is not supported"
        raise ValueError(msg) from error


def _store_size(record: dict[str, Any]) -> StoreSize:
    try:
        return StoreSize(required_string(record, "store_size"))
    except ValueError as error:
        msg = "store_size must be one of: small, medium, large"
        raise ValueError(msg) from error


def _positive_float(record: dict[str, Any], field_name: str) -> float:
    value = record.get(field_name)
    if not isinstance(value, (int, float)) or isinstance(value, bool) or value <= 0:
        msg = f"'{field_name}' must be a positive number"
        raise ValueError(msg)
    return float(value)


def _positive_int(record: dict[str, Any], field_name: str) -> int:
    value = record.get(field_name)
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        msg = f"'{field_name}' must be a positive integer"
        raise ValueError(msg)
    return value


def _date_value(record: dict[str, Any], field_name: str) -> date:
    value = required_string(record, field_name)
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        msg = f"'{field_name}' must be an ISO-8601 date"
        raise ValueError(msg) from error


def _bool_value(record: dict[str, Any], field_name: str) -> bool:
    value = record.get(field_name)
    if not isinstance(value, bool):
        msg = f"'{field_name}' must be a boolean"
        raise ValueError(msg)
    return value
