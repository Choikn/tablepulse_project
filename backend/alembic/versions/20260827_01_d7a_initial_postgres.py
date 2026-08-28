"""Create the D7-A PostgreSQL operational schema.

Revision ID: 20260827_01
Revises:
Create Date: 2026-08-27
"""

from __future__ import annotations

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "20260827_01"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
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
    )
    op.create_table(
        "inventory",
        sa.Column("store_id", sa.String(length=100), primary_key=True),
        sa.Column("ingredient_id", sa.String(length=100), primary_key=True),
        sa.Column("quantity", sa.Numeric(), nullable=False),
        sa.Column("unit", sa.String(length=30), nullable=False),
        sa.CheckConstraint("quantity >= 0", name="ck_inventory_non_negative_quantity"),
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
    )
    op.create_table(
        "orders",
        sa.Column("order_id", sa.String(length=255), primary_key=True),
        sa.Column("store_id", sa.String(length=100), nullable=False),
        sa.Column("menu_id", sa.String(length=100), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("unit_price", sa.Integer(), nullable=False),
        sa.Column("total_price", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(length=30), nullable=False),
        sa.CheckConstraint("quantity > 0", name="ck_orders_positive_quantity"),
        sa.CheckConstraint("unit_price > 0", name="ck_orders_positive_unit_price"),
        sa.CheckConstraint("total_price > 0", name="ck_orders_positive_total_price"),
        sa.CheckConstraint("status = 'CONFIRMED'", name="ck_orders_confirmed_status"),
    )
    op.create_index("ix_orders_store_id", "orders", ["store_id"])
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
        sa.CheckConstraint(
            "ordered_quantity > 0", name="ck_purchase_orders_positive_quantity"
        ),
        sa.CheckConstraint(
            "status IN ('ORDERED', 'RECEIVED')", name="ck_purchase_orders_status"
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
