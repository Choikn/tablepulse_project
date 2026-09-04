"""Idempotent PostgreSQL bootstrap for Stable Restaurant Master Data."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from backend.app.db_models import (
    AreaRecord,
    IngredientRecord,
    MenuRecord,
    RecipeRecord,
    StoreMenuRecord,
    StoreRecord,
    SupplierRecord,
)
from backend.app.master_data import BackendMasterData
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session


def bootstrap_postgres_master_data(
    session: Session, master_data: BackendMasterData
) -> None:
    """Upsert Stable Master Seed records before Operational Snapshot bootstrap."""
    with session.begin():
        _upsert(
            session,
            AreaRecord,
            [
                {
                    "area_id": str(item["area_id"]),
                    "region": str(item["region"]),
                    "district": str(item["district"]),
                    "commercial_type": str(item["commercial_type"]),
                    "weekday_demand_index": Decimal(str(item["weekday_demand_index"])),
                    "weekend_demand_index": Decimal(str(item["weekend_demand_index"])),
                    "lunch_demand_index": Decimal(str(item["lunch_demand_index"])),
                    "dinner_demand_index": Decimal(str(item["dinner_demand_index"])),
                }
                for item in master_data.areas
            ],
            ("area_id",),
        )
        _upsert(
            session,
            SupplierRecord,
            [
                {
                    "supplier_id": item.supplier_id,
                    "name": item.name,
                    "lead_time_days": item.lead_time_days,
                }
                for item in master_data.suppliers
            ],
            ("supplier_id",),
        )
        _upsert(
            session,
            StoreRecord,
            [
                {
                    "store_id": item.store_id,
                    "name": item.name,
                    "area_id": item.area_id,
                    "store_size": item.store_size,
                    "seat_count": item.seat_count,
                    "opened_at": date.fromisoformat(item.opened_at),
                    "is_active": item.is_active,
                }
                for item in master_data.stores
            ],
            ("store_id",),
        )
        _upsert(
            session,
            MenuRecord,
            [
                {"menu_id": item.menu_id, "name": item.name, "category": item.category}
                for item in master_data.menus
            ],
            ("menu_id",),
        )
        _upsert(
            session,
            IngredientRecord,
            [
                {
                    "ingredient_id": item.ingredient_id,
                    "name": item.name,
                    "unit": item.unit,
                    "supplier_id": item.supplier_id,
                }
                for item in master_data.ingredients
            ],
            ("ingredient_id",),
        )
        _upsert(
            session,
            StoreMenuRecord,
            [
                {
                    "store_id": item.store_id,
                    "menu_id": item.menu_id,
                    "unit_price": item.unit_price,
                    "is_active": item.is_active,
                }
                for item in master_data.store_menus
            ],
            ("store_id", "menu_id"),
        )
        _upsert(
            session,
            RecipeRecord,
            [
                {
                    "menu_id": item.menu_id,
                    "ingredient_id": item.ingredient_id,
                    "quantity": item.quantity,
                }
                for item in master_data.recipes
            ],
            ("menu_id", "ingredient_id"),
        )
        _validate_operational_foreign_keys(session)


def _upsert(
    session: Session,
    model: type[object],
    rows: list[dict[str, object]],
    keys: tuple[str, ...],
) -> None:
    if not rows:
        return
    statement = insert(model).values(rows)
    session.execute(
        statement.on_conflict_do_update(
            index_elements=list(keys),
            set_={
                name: statement.excluded[name] for name in rows[0] if name not in keys
            },
        )
    )


def _validate_operational_foreign_keys(session: Session) -> None:
    for name in _OPERATIONAL_FK_CONSTRAINTS:
        session.execute(text(f"ALTER TABLE {name[0]} VALIDATE CONSTRAINT {name[1]}"))


_OPERATIONAL_FK_CONSTRAINTS = (
    ("store_operational_status", "fk_store_operational_status_store"),
    ("inventory", "fk_inventory_store"),
    ("inventory", "fk_inventory_ingredient"),
    ("inventory_movements", "fk_inventory_movements_store"),
    ("inventory_movements", "fk_inventory_movements_ingredient"),
    ("inventory_policies", "fk_inventory_policies_store"),
    ("inventory_policies", "fk_inventory_policies_ingredient"),
    ("orders", "fk_orders_store"),
    ("order_items", "fk_order_items_menu"),
    ("purchase_orders", "fk_purchase_orders_store"),
    ("purchase_orders", "fk_purchase_orders_supplier"),
    ("purchase_orders", "fk_purchase_orders_ingredient"),
)
