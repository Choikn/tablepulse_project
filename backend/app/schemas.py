"""FastAPI wire models, deliberately separate from RuntimeState objects."""

from __future__ import annotations

from datetime import datetime

from backend.app.state import OrderStatus, PurchaseOrderStatus
from pydantic import BaseModel, Field


class ErrorResponse(BaseModel):
    code: str
    message: str
    menu_id: str | None = None


class InventoryItemResponse(BaseModel):
    ingredient_id: str
    ingredient_name: str
    quantity: str
    unit: str


class InventoryResponse(BaseModel):
    store_id: str
    items: list[InventoryItemResponse]


class MenuAvailabilityItemResponse(BaseModel):
    menu_id: str
    name: str
    unit_price: int
    available: bool


class MenuAvailabilityResponse(BaseModel):
    """Availability means the current state can fulfill one serving."""

    store_id: str
    menus: list[MenuAvailabilityItemResponse]


class PurchaseOrderResponse(BaseModel):
    purchase_order_id: str
    supplier_id: str
    ingredient_id: str
    ordered_quantity: str
    unit: str
    ordered_at: datetime
    expected_at: datetime
    status: PurchaseOrderStatus
    received_at: datetime | None


class PurchaseOrdersResponse(BaseModel):
    store_id: str
    purchase_orders: list[PurchaseOrderResponse]


class CreateOrderRequest(BaseModel):
    menu_id: str
    quantity: int = Field(gt=0)


class OrderResponse(BaseModel):
    order_id: str
    store_id: str
    menu_id: str
    quantity: int
    unit_price: int
    total_price: int
    created_at: datetime
    status: OrderStatus


class ReceiptResponse(BaseModel):
    purchase_order_id: str
    store_id: str
    status: PurchaseOrderStatus
    received_quantity: str
    received_at: datetime
    remaining_quantity: str
