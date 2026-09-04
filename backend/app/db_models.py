"""D7 PostgreSQL operational projection, ledger, and outbox tables."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class AreaRecord(Base):
    __tablename__ = "areas"

    area_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    region: Mapped[str] = mapped_column(String(100), nullable=False)
    district: Mapped[str] = mapped_column(String(100), nullable=False)
    commercial_type: Mapped[str] = mapped_column(String(100), nullable=False)
    weekday_demand_index: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    weekend_demand_index: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    lunch_demand_index: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    dinner_demand_index: Mapped[Decimal] = mapped_column(Numeric, nullable=False)


class StoreRecord(Base):
    __tablename__ = "stores"

    store_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    area_id: Mapped[str] = mapped_column(
        ForeignKey("areas.area_id"), nullable=False, index=True
    )
    store_size: Mapped[str] = mapped_column(String(30), nullable=False)
    seat_count: Mapped[int] = mapped_column(Integer, nullable=False)
    opened_at: Mapped[date] = mapped_column(nullable=False)
    is_active: Mapped[bool] = mapped_column(nullable=False)


class MenuRecord(Base):
    __tablename__ = "menus"

    menu_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    category: Mapped[str] = mapped_column(String(100), nullable=False)


class SupplierRecord(Base):
    __tablename__ = "suppliers"

    supplier_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    lead_time_days: Mapped[int] = mapped_column(Integer, nullable=False)


class StoreMenuRecord(Base):
    __tablename__ = "store_menus"

    store_id: Mapped[str] = mapped_column(
        ForeignKey("stores.store_id"), primary_key=True
    )
    menu_id: Mapped[str] = mapped_column(ForeignKey("menus.menu_id"), primary_key=True)
    unit_price: Mapped[int] = mapped_column(Integer, nullable=False)
    is_active: Mapped[bool] = mapped_column(nullable=False)


class IngredientRecord(Base):
    __tablename__ = "ingredients"

    ingredient_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    unit: Mapped[str] = mapped_column(String(30), nullable=False)
    supplier_id: Mapped[str] = mapped_column(
        ForeignKey("suppliers.supplier_id"), nullable=False, index=True
    )


class RecipeRecord(Base):
    __tablename__ = "recipes"

    menu_id: Mapped[str] = mapped_column(ForeignKey("menus.menu_id"), primary_key=True)
    ingredient_id: Mapped[str] = mapped_column(
        ForeignKey("ingredients.ingredient_id"), primary_key=True
    )
    quantity: Mapped[Decimal] = mapped_column(Numeric, nullable=False)


class BootstrapMetadata(Base):
    __tablename__ = "bootstrap_metadata"

    bootstrap_key: Mapped[str] = mapped_column(String(100), primary_key=True)
    snapshot_schema_version: Mapped[str] = mapped_column(String(20), nullable=False)
    snapshot_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    snapshot_run_id: Mapped[str] = mapped_column(String(255), nullable=False)
    bootstrapped_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )


class StoreOperationalStatusRecord(Base):
    __tablename__ = "store_operational_status"
    __table_args__ = (
        CheckConstraint(
            "status IN ('INITIALIZED', 'NOT_INITIALIZED')",
            name="ck_store_operational_status_status",
        ),
    )

    store_id: Mapped[str] = mapped_column(
        ForeignKey("stores.store_id"), primary_key=True
    )
    status: Mapped[str] = mapped_column(String(30), nullable=False)
    initialized_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    bootstrap_source: Mapped[str] = mapped_column(String(100), nullable=False)


class InventoryRecord(Base):
    __tablename__ = "inventory"
    __table_args__ = (
        CheckConstraint("quantity >= 0", name="ck_inventory_non_negative_quantity"),
    )

    store_id: Mapped[str] = mapped_column(
        ForeignKey("stores.store_id"), primary_key=True
    )
    ingredient_id: Mapped[str] = mapped_column(
        ForeignKey("ingredients.ingredient_id"), primary_key=True
    )
    quantity: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    unit: Mapped[str] = mapped_column(String(30), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class InventoryMovementRecord(Base):
    __tablename__ = "inventory_movements"
    __table_args__ = (
        CheckConstraint(
            "movement_type IN "
            "('OPENING_BALANCE', 'SALE_CONSUMPTION', 'RECEIPT', 'ADJUSTMENT')",
            name="ck_inventory_movement_type",
        ),
        CheckConstraint(
            "quantity_delta <> 0", name="ck_inventory_movement_non_zero_delta"
        ),
        Index(
            "ix_inventory_movements_store_ingredient_occurred",
            "store_id",
            "ingredient_id",
            "occurred_at",
            "movement_id",
        ),
        Index(
            "ix_inventory_movements_reference",
            "reference_type",
            "reference_id",
        ),
    )

    movement_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    store_id: Mapped[str] = mapped_column(ForeignKey("stores.store_id"), nullable=False)
    ingredient_id: Mapped[str] = mapped_column(
        ForeignKey("ingredients.ingredient_id"), nullable=False
    )
    movement_type: Mapped[str] = mapped_column(String(30), nullable=False)
    quantity_delta: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    unit: Mapped[str] = mapped_column(String(30), nullable=False)
    reference_type: Mapped[str] = mapped_column(String(50), nullable=False)
    reference_id: Mapped[str] = mapped_column(String(255), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    reason: Mapped[str | None] = mapped_column(String(100), nullable=True)
    note: Mapped[str | None] = mapped_column(Text, nullable=True)


class InventoryPolicyRecord(Base):
    __tablename__ = "inventory_policies"
    __table_args__ = (
        CheckConstraint(
            "reorder_point >= 0", name="ck_inventory_policy_non_negative_point"
        ),
        CheckConstraint(
            "target_quantity >= reorder_point",
            name="ck_inventory_policy_target_at_least_point",
        ),
    )

    store_id: Mapped[str] = mapped_column(
        ForeignKey("stores.store_id"), primary_key=True
    )
    ingredient_id: Mapped[str] = mapped_column(
        ForeignKey("ingredients.ingredient_id"), primary_key=True
    )
    reorder_point: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    target_quantity: Mapped[Decimal] = mapped_column(Numeric, nullable=False)


class OrderRecord(Base):
    __tablename__ = "orders"
    __table_args__ = (
        CheckConstraint("total_amount > 0", name="ck_orders_positive_total_amount"),
        CheckConstraint("status = 'CONFIRMED'", name="ck_orders_confirmed_status"),
    )

    order_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    store_id: Mapped[str] = mapped_column(
        ForeignKey("stores.store_id"), nullable=False, index=True
    )
    total_amount: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    status: Mapped[str] = mapped_column(String(30), nullable=False)


class OrderItemRecord(Base):
    __tablename__ = "order_items"
    __table_args__ = (
        UniqueConstraint("order_id", "menu_id", name="uq_order_items_order_menu"),
        CheckConstraint("quantity > 0", name="ck_order_items_positive_quantity"),
        CheckConstraint("unit_price > 0", name="ck_order_items_positive_unit_price"),
    )

    order_item_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    order_id: Mapped[str] = mapped_column(ForeignKey("orders.order_id"), nullable=False)
    menu_id: Mapped[str] = mapped_column(ForeignKey("menus.menu_id"), nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    unit_price: Mapped[int] = mapped_column(Integer, nullable=False)


class PurchaseOrderRecord(Base):
    __tablename__ = "purchase_orders"
    __table_args__ = (
        CheckConstraint(
            "ordered_quantity > 0", name="ck_purchase_orders_positive_quantity"
        ),
        CheckConstraint(
            "status IN ('ORDERED', 'RECEIVED')", name="ck_purchase_orders_status"
        ),
        Index(
            "uq_purchase_orders_pending_store_ingredient",
            "store_id",
            "ingredient_id",
            unique=True,
            postgresql_where=text("status = 'ORDERED'"),
        ),
    )

    purchase_order_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    store_id: Mapped[str] = mapped_column(
        ForeignKey("stores.store_id"), nullable=False, index=True
    )
    supplier_id: Mapped[str] = mapped_column(
        ForeignKey("suppliers.supplier_id"), nullable=False
    )
    ingredient_id: Mapped[str] = mapped_column(
        ForeignKey("ingredients.ingredient_id"), nullable=False
    )
    ordered_quantity: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    unit: Mapped[str] = mapped_column(String(30), nullable=False)
    ordered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    expected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    run_id: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(String(30), nullable=False)
    received_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)


class IdempotencyRequestRecord(Base):
    __tablename__ = "idempotency_requests"
    __table_args__ = (
        CheckConstraint(
            "status IN ('IN_PROGRESS', 'COMPLETED')",
            name="ck_idempotency_requests_status",
        ),
    )

    store_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(255), primary_key=True)
    request_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    order_id: Mapped[str | None] = mapped_column(
        ForeignKey("orders.order_id"), nullable=True
    )
    status: Mapped[str] = mapped_column(String(30), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class OutboxEventRecord(Base):
    __tablename__ = "outbox_events"
    __table_args__ = (
        UniqueConstraint("event_id", name="uq_outbox_events_event_id"),
        Index(
            "ix_outbox_events_pending",
            "published_at",
            "available_at",
            "created_at",
        ),
    )

    outbox_id: Mapped[UUID] = mapped_column(
        PostgreSQLUUID(as_uuid=True), primary_key=True, default=uuid4
    )
    event_id: Mapped[str] = mapped_column(String(255), nullable=False)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    aggregate_type: Mapped[str] = mapped_column(String(100), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(255), nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    locked_by: Mapped[str | None] = mapped_column(String(255), nullable=True)
    locked_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
