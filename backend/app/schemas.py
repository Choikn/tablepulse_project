"""FastAPI wire models, deliberately separate from RuntimeState objects."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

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


class RealtimeAreaResponse(BaseModel):
    area_id: str
    region: str
    district: str
    commercial_type: str
    weekday_demand_index: float
    weekend_demand_index: float
    lunch_demand_index: float
    dinner_demand_index: float


class RealtimeStoreResponse(BaseModel):
    store_id: str
    name: str
    area_id: str
    store_size: str
    seat_count: int
    opened_at: str
    is_active: bool


class RealtimeMenuResponse(BaseModel):
    menu_id: str
    name: str
    category: str


class RealtimeStoreMenuResponse(BaseModel):
    store_id: str
    menu_id: str
    unit_price: int
    is_active: bool


class RealtimeSupplierResponse(BaseModel):
    supplier_id: str
    name: str
    lead_time_days: int


class RealtimeIngredientResponse(BaseModel):
    ingredient_id: str
    name: str
    unit: str
    supplier_id: str


class RealtimeRecipeResponse(BaseModel):
    menu_id: str
    ingredient_id: str
    quantity: str


class RealtimeMasterDataResponse(BaseModel):
    """Seed-compatible Stable Master Data for Realtime Producer startup."""

    areas: list[RealtimeAreaResponse]
    stores: list[RealtimeStoreResponse]
    menus: list[RealtimeMenuResponse]
    store_menus: list[RealtimeStoreMenuResponse]
    suppliers: list[RealtimeSupplierResponse]
    ingredients: list[RealtimeIngredientResponse]
    recipes: list[RealtimeRecipeResponse]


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


class DemoPurchaseOrderItemRequest(BaseModel):
    ingredient_id: str = Field(min_length=1, max_length=255)
    quantity: Decimal = Field(gt=0)


class DemoPurchaseOrderRequest(BaseModel):
    """Dev/demo-only replenishment request; never enabled by default."""

    demo_run_id: str = Field(min_length=1, max_length=255)
    items: list[DemoPurchaseOrderItemRequest] = Field(min_length=1)


class DemoPurchaseOrderResponse(BaseModel):
    demo_run_id: str
    purchase_orders: list[PurchaseOrderResponse]


class CreateOrderItemRequest(BaseModel):
    menu_id: str
    quantity: int = Field(gt=0)


class CreateOrderRequest(BaseModel):
    items: list[CreateOrderItemRequest] = Field(min_length=1)


class OrderItemResponse(CreateOrderItemRequest):
    unit_price: int


class OrderResponse(BaseModel):
    order_id: str
    store_id: str
    items: list[OrderItemResponse]
    total_amount: int
    created_at: datetime
    status: OrderStatus


class ReceiptResponse(BaseModel):
    purchase_order_id: str
    store_id: str
    status: PurchaseOrderStatus
    received_quantity: str
    received_at: datetime
    remaining_quantity: str
