"""Persist Stable Restaurant Master Data and link operational records.

Revision ID: 20260902_03
Revises: 20260831_02
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "20260902_03"
down_revision = "20260831_02"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "areas",
        sa.Column("area_id", sa.String(length=100), primary_key=True),
        sa.Column("region", sa.String(length=100), nullable=False),
        sa.Column("district", sa.String(length=100), nullable=False),
        sa.Column("commercial_type", sa.String(length=100), nullable=False),
        sa.Column("weekday_demand_index", sa.Numeric(), nullable=False),
        sa.Column("weekend_demand_index", sa.Numeric(), nullable=False),
        sa.Column("lunch_demand_index", sa.Numeric(), nullable=False),
        sa.Column("dinner_demand_index", sa.Numeric(), nullable=False),
    )
    op.create_table(
        "suppliers",
        sa.Column("supplier_id", sa.String(length=100), primary_key=True),
        sa.Column("name", sa.String(length=255), nullable=False),
    )
    op.create_table(
        "stores",
        sa.Column("store_id", sa.String(length=100), primary_key=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("area_id", sa.String(length=100), nullable=False),
        sa.Column("store_size", sa.String(length=30), nullable=False),
        sa.Column("seat_count", sa.Integer(), nullable=False),
        sa.Column("opened_at", sa.Date(), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.ForeignKeyConstraint(["area_id"], ["areas.area_id"]),
    )
    op.create_index("ix_stores_area_id", "stores", ["area_id"])
    op.create_table(
        "menus",
        sa.Column("menu_id", sa.String(length=100), primary_key=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("category", sa.String(length=100), nullable=False),
    )
    op.create_table(
        "ingredients",
        sa.Column("ingredient_id", sa.String(length=100), primary_key=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("unit", sa.String(length=30), nullable=False),
        sa.Column("supplier_id", sa.String(length=100), nullable=False),
        sa.ForeignKeyConstraint(["supplier_id"], ["suppliers.supplier_id"]),
    )
    op.create_index("ix_ingredients_supplier_id", "ingredients", ["supplier_id"])
    op.create_table(
        "store_menus",
        sa.Column("store_id", sa.String(length=100), nullable=False),
        sa.Column("menu_id", sa.String(length=100), nullable=False),
        sa.Column("unit_price", sa.Integer(), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.ForeignKeyConstraint(["store_id"], ["stores.store_id"]),
        sa.ForeignKeyConstraint(["menu_id"], ["menus.menu_id"]),
        sa.PrimaryKeyConstraint("store_id", "menu_id"),
    )
    op.create_table(
        "recipes",
        sa.Column("menu_id", sa.String(length=100), nullable=False),
        sa.Column("ingredient_id", sa.String(length=100), nullable=False),
        sa.Column("quantity", sa.Numeric(), nullable=False),
        sa.ForeignKeyConstraint(["menu_id"], ["menus.menu_id"]),
        sa.ForeignKeyConstraint(["ingredient_id"], ["ingredients.ingredient_id"]),
        sa.PrimaryKeyConstraint("menu_id", "ingredient_id"),
    )
    for table, name, columns, reference in _OPERATIONAL_FKS:
        op.execute(
            f"ALTER TABLE {table} ADD CONSTRAINT {name} FOREIGN KEY ({columns}) "
            f"REFERENCES {reference} NOT VALID"
        )


def downgrade() -> None:
    for table, name, _, _ in reversed(_OPERATIONAL_FKS):
        op.drop_constraint(name, table, type_="foreignkey")
    op.drop_table("recipes")
    op.drop_table("store_menus")
    op.drop_index("ix_ingredients_supplier_id", table_name="ingredients")
    op.drop_table("ingredients")
    op.drop_table("menus")
    op.drop_index("ix_stores_area_id", table_name="stores")
    op.drop_table("stores")
    op.drop_table("suppliers")
    op.drop_table("areas")


_OPERATIONAL_FKS = (
    (
        "store_operational_status",
        "fk_store_operational_status_store",
        "store_id",
        "stores(store_id)",
    ),
    ("inventory", "fk_inventory_store", "store_id", "stores(store_id)"),
    (
        "inventory",
        "fk_inventory_ingredient",
        "ingredient_id",
        "ingredients(ingredient_id)",
    ),
    (
        "inventory_movements",
        "fk_inventory_movements_store",
        "store_id",
        "stores(store_id)",
    ),
    (
        "inventory_movements",
        "fk_inventory_movements_ingredient",
        "ingredient_id",
        "ingredients(ingredient_id)",
    ),
    (
        "inventory_policies",
        "fk_inventory_policies_store",
        "store_id",
        "stores(store_id)",
    ),
    (
        "inventory_policies",
        "fk_inventory_policies_ingredient",
        "ingredient_id",
        "ingredients(ingredient_id)",
    ),
    ("orders", "fk_orders_store", "store_id", "stores(store_id)"),
    ("order_items", "fk_order_items_menu", "menu_id", "menus(menu_id)"),
    ("purchase_orders", "fk_purchase_orders_store", "store_id", "stores(store_id)"),
    (
        "purchase_orders",
        "fk_purchase_orders_supplier",
        "supplier_id",
        "suppliers(supplier_id)",
    ),
    (
        "purchase_orders",
        "fk_purchase_orders_ingredient",
        "ingredient_id",
        "ingredients(ingredient_id)",
    ),
)
