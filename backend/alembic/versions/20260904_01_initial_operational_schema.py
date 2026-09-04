"""Create the complete TABLEPULSE PostgreSQL operational schema.

Revision ID: 20260904_01
Revises:
Create Date: 2026-09-04

This is the development baseline migration. It intentionally contains the
current final schema rather than preserving pre-release migration history.
"""

from __future__ import annotations

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "20260904_01"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Stable master data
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
        sa.Column("lead_time_days", sa.Integer(), nullable=False),
    )
    op.create_table(
        "menus",
        sa.Column("menu_id", sa.String(length=100), primary_key=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("category", sa.String(length=100), nullable=False),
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

    # Bootstrap state and operational inventory
    op.create_table(
        "bootstrap_metadata",
        sa.Column("bootstrap_key", sa.String(length=100), primary_key=True),
        sa.Column("snapshot_schema_version", sa.String(length=20), nullable=False),
        sa.Column("snapshot_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("snapshot_run_id", sa.String(length=255), nullable=False),
        sa.Column("bootstrapped_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_table(
        "store_operational_status",
        sa.Column("store_id", sa.String(length=100), primary_key=True),
        sa.Column("status", sa.String(length=30), nullable=False),
        sa.Column("initialized_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("bootstrap_source", sa.String(length=100), nullable=False),
        sa.CheckConstraint(
            "status IN ('INITIALIZED', 'NOT_INITIALIZED')",
            name="ck_store_operational_status_status",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"],
            ["stores.store_id"],
            name="fk_store_operational_status_store",
        ),
    )
    op.create_table(
        "inventory",
        sa.Column("store_id", sa.String(length=100), primary_key=True),
        sa.Column("ingredient_id", sa.String(length=100), primary_key=True),
        sa.Column("quantity", sa.Numeric(), nullable=False),
        sa.Column("unit", sa.String(length=30), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False, server_default="0"),
        sa.CheckConstraint("quantity >= 0", name="ck_inventory_non_negative_quantity"),
        sa.ForeignKeyConstraint(
            ["store_id"], ["stores.store_id"], name="fk_inventory_store"
        ),
        sa.ForeignKeyConstraint(
            ["ingredient_id"],
            ["ingredients.ingredient_id"],
            name="fk_inventory_ingredient",
        ),
    )
    op.create_table(
        "inventory_movements",
        sa.Column("movement_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("store_id", sa.String(length=100), nullable=False),
        sa.Column("ingredient_id", sa.String(length=100), nullable=False),
        sa.Column("movement_type", sa.String(length=30), nullable=False),
        sa.Column("quantity_delta", sa.Numeric(), nullable=False),
        sa.Column("unit", sa.String(length=30), nullable=False),
        sa.Column("reference_type", sa.String(length=50), nullable=False),
        sa.Column("reference_id", sa.String(length=255), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("reason", sa.String(length=100), nullable=True),
        sa.Column("note", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "movement_type IN "
            "('OPENING_BALANCE', 'SALE_CONSUMPTION', 'RECEIPT', 'ADJUSTMENT')",
            name="ck_inventory_movement_type",
        ),
        sa.CheckConstraint(
            "quantity_delta <> 0", name="ck_inventory_movement_non_zero_delta"
        ),
        sa.ForeignKeyConstraint(
            ["store_id"], ["stores.store_id"], name="fk_inventory_movements_store"
        ),
        sa.ForeignKeyConstraint(
            ["ingredient_id"],
            ["ingredients.ingredient_id"],
            name="fk_inventory_movements_ingredient",
        ),
    )
    op.create_index(
        "ix_inventory_movements_store_ingredient_occurred",
        "inventory_movements",
        ["store_id", "ingredient_id", "occurred_at", "movement_id"],
    )
    op.create_index(
        "ix_inventory_movements_reference",
        "inventory_movements",
        ["reference_type", "reference_id"],
    )
    op.create_table(
        "inventory_policies",
        sa.Column("store_id", sa.String(length=100), primary_key=True),
        sa.Column("ingredient_id", sa.String(length=100), primary_key=True),
        sa.Column("reorder_point", sa.Numeric(), nullable=False),
        sa.Column("target_quantity", sa.Numeric(), nullable=False),
        sa.CheckConstraint(
            "reorder_point >= 0", name="ck_inventory_policy_non_negative_point"
        ),
        sa.CheckConstraint(
            "target_quantity >= reorder_point",
            name="ck_inventory_policy_target_at_least_point",
        ),
        sa.ForeignKeyConstraint(
            ["store_id"], ["stores.store_id"], name="fk_inventory_policies_store"
        ),
        sa.ForeignKeyConstraint(
            ["ingredient_id"],
            ["ingredients.ingredient_id"],
            name="fk_inventory_policies_ingredient",
        ),
    )

    # Realtime orders, procurement, idempotency, and outbox
    op.create_table(
        "orders",
        sa.Column("order_id", sa.String(length=255), primary_key=True),
        sa.Column("store_id", sa.String(length=100), nullable=False),
        sa.Column("total_amount", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(length=30), nullable=False),
        sa.CheckConstraint("total_amount > 0", name="ck_orders_positive_total_amount"),
        sa.CheckConstraint("status = 'CONFIRMED'", name="ck_orders_confirmed_status"),
        sa.ForeignKeyConstraint(
            ["store_id"], ["stores.store_id"], name="fk_orders_store"
        ),
    )
    op.create_index("ix_orders_store_id", "orders", ["store_id"])
    op.create_table(
        "order_items",
        sa.Column("order_item_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("order_id", sa.String(length=255), nullable=False),
        sa.Column("menu_id", sa.String(length=100), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("unit_price", sa.Integer(), nullable=False),
        sa.UniqueConstraint("order_id", "menu_id", name="uq_order_items_order_menu"),
        sa.CheckConstraint("quantity > 0", name="ck_order_items_positive_quantity"),
        sa.CheckConstraint("unit_price > 0", name="ck_order_items_positive_unit_price"),
        sa.ForeignKeyConstraint(["order_id"], ["orders.order_id"]),
        sa.ForeignKeyConstraint(
            ["menu_id"], ["menus.menu_id"], name="fk_order_items_menu"
        ),
    )
    op.create_table(
        "purchase_orders",
        sa.Column("purchase_order_id", sa.String(length=255), primary_key=True),
        sa.Column("store_id", sa.String(length=100), nullable=False),
        sa.Column("supplier_id", sa.String(length=100), nullable=False),
        sa.Column("ingredient_id", sa.String(length=100), nullable=False),
        sa.Column("ordered_quantity", sa.Numeric(), nullable=False),
        sa.Column("unit", sa.String(length=30), nullable=False),
        sa.Column("ordered_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expected_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("run_id", sa.String(length=255), nullable=False),
        sa.Column("status", sa.String(length=30), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("version", sa.Integer(), nullable=False, server_default="1"),
        sa.CheckConstraint(
            "ordered_quantity > 0", name="ck_purchase_orders_positive_quantity"
        ),
        sa.CheckConstraint(
            "status IN ('ORDERED', 'RECEIVED')", name="ck_purchase_orders_status"
        ),
        sa.ForeignKeyConstraint(
            ["store_id"], ["stores.store_id"], name="fk_purchase_orders_store"
        ),
        sa.ForeignKeyConstraint(
            ["supplier_id"],
            ["suppliers.supplier_id"],
            name="fk_purchase_orders_supplier",
        ),
        sa.ForeignKeyConstraint(
            ["ingredient_id"],
            ["ingredients.ingredient_id"],
            name="fk_purchase_orders_ingredient",
        ),
    )
    op.create_index("ix_purchase_orders_store_id", "purchase_orders", ["store_id"])
    op.create_index(
        "uq_purchase_orders_pending_store_ingredient",
        "purchase_orders",
        ["store_id", "ingredient_id"],
        unique=True,
        postgresql_where=sa.text("status = 'ORDERED'"),
    )
    op.create_table(
        "idempotency_requests",
        sa.Column("store_id", sa.String(length=100), primary_key=True),
        sa.Column("idempotency_key", sa.String(length=255), primary_key=True),
        sa.Column("request_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("order_id", sa.String(length=255), nullable=True),
        sa.Column("status", sa.String(length=30), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('IN_PROGRESS', 'COMPLETED')",
            name="ck_idempotency_requests_status",
        ),
        sa.ForeignKeyConstraint(["order_id"], ["orders.order_id"]),
    )
    op.create_table(
        "outbox_events",
        sa.Column("outbox_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("event_id", sa.String(length=255), nullable=False),
        sa.Column("event_type", sa.String(length=100), nullable=False),
        sa.Column("aggregate_type", sa.String(length=100), nullable=False),
        sa.Column("aggregate_id", sa.String(length=255), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("locked_by", sa.String(length=255), nullable=True),
        sa.Column("locked_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.UniqueConstraint("event_id", name="uq_outbox_events_event_id"),
    )
    op.create_index(
        "ix_outbox_events_pending",
        "outbox_events",
        ["published_at", "available_at", "created_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_outbox_events_pending", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_table("idempotency_requests")
    op.drop_index(
        "uq_purchase_orders_pending_store_ingredient", table_name="purchase_orders"
    )
    op.drop_index("ix_purchase_orders_store_id", table_name="purchase_orders")
    op.drop_table("purchase_orders")
    op.drop_table("order_items")
    op.drop_index("ix_orders_store_id", table_name="orders")
    op.drop_table("orders")
    op.drop_table("inventory_policies")
    op.drop_index("ix_inventory_movements_reference", table_name="inventory_movements")
    op.drop_index(
        "ix_inventory_movements_store_ingredient_occurred",
        table_name="inventory_movements",
    )
    op.drop_table("inventory_movements")
    op.drop_table("inventory")
    op.drop_table("store_operational_status")
    op.drop_table("bootstrap_metadata")
    op.drop_table("recipes")
    op.drop_table("store_menus")
    op.drop_index("ix_ingredients_supplier_id", table_name="ingredients")
    op.drop_table("ingredients")
    op.drop_index("ix_stores_area_id", table_name="stores")
    op.drop_table("stores")
    op.drop_table("menus")
    op.drop_table("suppliers")
    op.drop_table("areas")
