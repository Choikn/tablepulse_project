"""Add multi-item orders and observable operational sequences.

Revision ID: 20260831_02
Revises: 20260827_01
"""

from __future__ import annotations

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "20260831_02"
down_revision = "20260827_01"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "inventory",
        sa.Column("version", sa.Integer(), server_default="0", nullable=False),
    )
    op.add_column(
        "purchase_orders",
        sa.Column("version", sa.Integer(), server_default="1", nullable=False),
    )
    op.add_column("orders", sa.Column("total_amount", sa.Integer(), nullable=True))
    op.execute("UPDATE orders SET total_amount = total_price")
    op.alter_column("orders", "total_amount", nullable=False)
    op.create_check_constraint(
        "ck_orders_positive_total_amount", "orders", "total_amount > 0"
    )
    op.drop_constraint("ck_orders_positive_quantity", "orders")
    op.drop_constraint("ck_orders_positive_unit_price", "orders")
    op.drop_constraint("ck_orders_positive_total_price", "orders")
    op.drop_column("orders", "menu_id")
    op.drop_column("orders", "quantity")
    op.drop_column("orders", "unit_price")
    op.drop_column("orders", "total_price")
    op.create_table(
        "order_items",
        sa.Column("order_item_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "order_id",
            sa.String(length=255),
            sa.ForeignKey("orders.order_id"),
            nullable=False,
        ),
        sa.Column("menu_id", sa.String(length=100), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("unit_price", sa.Integer(), nullable=False),
        sa.UniqueConstraint("order_id", "menu_id", name="uq_order_items_order_menu"),
        sa.CheckConstraint("quantity > 0", name="ck_order_items_positive_quantity"),
        sa.CheckConstraint("unit_price > 0", name="ck_order_items_positive_unit_price"),
    )


def downgrade() -> None:
    op.drop_table("order_items")
    op.drop_constraint("ck_orders_positive_total_amount", "orders")
    op.add_column("orders", sa.Column("menu_id", sa.String(length=100), nullable=True))
    op.add_column("orders", sa.Column("quantity", sa.Integer(), nullable=True))
    op.add_column("orders", sa.Column("unit_price", sa.Integer(), nullable=True))
    op.add_column("orders", sa.Column("total_price", sa.Integer(), nullable=True))
    op.drop_column("orders", "total_amount")
    op.drop_column("purchase_orders", "version")
    op.drop_column("inventory", "version")
