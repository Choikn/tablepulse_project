"""Store-scoped read-only FastAPI routes."""

from __future__ import annotations

import os
from typing import Annotated

from backend.app.postgres_mutation_service import PostgresOperationalMutationService
from backend.app.schemas import (
    CreateOrderRequest,
    DemoPurchaseOrderRequest,
    DemoPurchaseOrderResponse,
    ErrorResponse,
    InventoryItemResponse,
    InventoryResponse,
    MenuAvailabilityItemResponse,
    MenuAvailabilityResponse,
    OrderItemResponse,
    OrderResponse,
    PurchaseOrderResponse,
    PurchaseOrdersResponse,
    RealtimeAreaResponse,
    RealtimeIngredientResponse,
    RealtimeMasterDataResponse,
    RealtimeMenuResponse,
    RealtimeRecipeResponse,
    RealtimeStoreMenuResponse,
    RealtimeStoreResponse,
    RealtimeSupplierResponse,
    ReceiptResponse,
)
from backend.app.service import OperationalApiError, OperationalStateService
from backend.app.state import PurchaseOrderStatus
from fastapi import APIRouter, Header, Query


def create_router(
    service: OperationalStateService | PostgresOperationalMutationService,
) -> APIRouter:
    router = APIRouter(tags=["store operations"])
    errors = {404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}}

    @router.get(
        "/realtime/master-data",
        response_model=RealtimeMasterDataResponse,
        summary="Read Stable Master Data for Realtime Producer startup",
    )
    def realtime_master_data() -> RealtimeMasterDataResponse:
        master_data = service.master_data_for_realtime()
        return RealtimeMasterDataResponse(
            areas=[
                RealtimeAreaResponse(
                    area_id=str(item["area_id"]),
                    region=str(item["region"]),
                    district=str(item["district"]),
                    commercial_type=str(item["commercial_type"]),
                    weekday_demand_index=float(item["weekday_demand_index"]),
                    weekend_demand_index=float(item["weekend_demand_index"]),
                    lunch_demand_index=float(item["lunch_demand_index"]),
                    dinner_demand_index=float(item["dinner_demand_index"]),
                )
                for item in master_data.areas
            ],
            stores=[
                RealtimeStoreResponse(
                    store_id=item.store_id,
                    name=item.name,
                    area_id=item.area_id,
                    store_size=item.store_size,
                    seat_count=item.seat_count,
                    opened_at=item.opened_at,
                    is_active=item.is_active,
                )
                for item in master_data.stores
            ],
            menus=[
                RealtimeMenuResponse(
                    menu_id=item.menu_id,
                    name=item.name,
                    category=item.category,
                )
                for item in master_data.menus
            ],
            store_menus=[
                RealtimeStoreMenuResponse(
                    store_id=item.store_id,
                    menu_id=item.menu_id,
                    unit_price=item.unit_price,
                    is_active=item.is_active,
                )
                for item in master_data.store_menus
            ],
            suppliers=[
                RealtimeSupplierResponse(
                    supplier_id=item.supplier_id,
                    name=item.name,
                    lead_time_days=item.lead_time_days,
                )
                for item in master_data.suppliers
            ],
            ingredients=[
                RealtimeIngredientResponse(
                    ingredient_id=item.ingredient_id,
                    name=item.name,
                    unit=item.unit,
                    supplier_id=item.supplier_id,
                )
                for item in master_data.ingredients
            ],
            recipes=[
                RealtimeRecipeResponse(
                    menu_id=item.menu_id,
                    ingredient_id=item.ingredient_id,
                    quantity=str(item.quantity),
                )
                for item in master_data.recipes
            ],
        )

    @router.get(
        "/stores/{store_id}/inventory",
        response_model=InventoryResponse,
        responses=errors,
        summary="Read current Store inventory",
    )
    def inventory(store_id: str) -> InventoryResponse:
        return InventoryResponse(
            store_id=store_id,
            items=[
                InventoryItemResponse(
                    ingredient_id=item.ingredient_id,
                    ingredient_name=item.ingredient_name,
                    quantity=str(item.quantity),
                    unit=item.unit,
                )
                for item in service.inventory_for(store_id)
            ],
        )

    @router.get(
        "/stores/{store_id}/menu-availability",
        response_model=MenuAvailabilityResponse,
        responses=errors,
        summary="Read one-serving menu availability for a Store",
        description=(
            "A menu is available only when every Recipe/BOM ingredient has "
            "enough current inventory for one serving."
        ),
    )
    def menu_availability(store_id: str) -> MenuAvailabilityResponse:
        return MenuAvailabilityResponse(
            store_id=store_id,
            menus=[
                MenuAvailabilityItemResponse(
                    menu_id=item.menu_id,
                    name=item.name,
                    unit_price=item.unit_price,
                    available=item.available,
                )
                for item in service.menu_availability_for(store_id)
            ],
        )

    @router.get(
        "/stores/{store_id}/purchase-orders",
        response_model=PurchaseOrdersResponse,
        responses=errors,
        summary="Read Runtime purchase orders for a Store",
    )
    def purchase_orders(
        store_id: str,
        status: Annotated[PurchaseOrderStatus | None, Query()] = None,
        ingredient_id: Annotated[list[str] | None, Query()] = None,
        latest: Annotated[bool, Query()] = False,
    ) -> PurchaseOrdersResponse:
        return PurchaseOrdersResponse(
            store_id=store_id,
            purchase_orders=[
                PurchaseOrderResponse(
                    purchase_order_id=item.purchase_order_id,
                    supplier_id=item.supplier_id,
                    ingredient_id=item.ingredient_id,
                    ordered_quantity=str(item.ordered_quantity),
                    unit=item.unit,
                    ordered_at=item.ordered_at,
                    expected_at=item.expected_at,
                    status=item.status,
                    received_at=item.received_at,
                )
                for item in service.purchase_orders_for(
                    store_id,
                    status=status,
                    ingredient_ids=(tuple(ingredient_id) if ingredient_id else None),
                    latest=latest,
                )
            ],
        )

    @router.post(
        "/internal/demo/stores/{store_id}/purchase-orders",
        response_model=DemoPurchaseOrderResponse,
        responses={**errors, 403: {"model": ErrorResponse}},
        status_code=201,
        summary="Create dev/demo replenishment purchase orders",
    )
    def create_demo_purchase_orders(
        store_id: str, request: DemoPurchaseOrderRequest
    ) -> DemoPurchaseOrderResponse:
        demo_enabled = os.getenv("DEMO_OPERATIONS_ENABLED", "false").lower() in {
            "1",
            "true",
            "yes",
        }
        environment = os.getenv("ENVIRONMENT", "").lower()
        if not demo_enabled or environment not in {"dev", "development", "demo"}:
            raise OperationalApiError(
                403,
                "DEMO_OPERATIONS_DISABLED",
                "demo operations are disabled",
            )
        if not isinstance(service, PostgresOperationalMutationService):
            raise OperationalApiError(
                503, "DEMO_OPERATIONS_UNAVAILABLE", "demo operations require postgres"
            )
        purchase_orders = service.create_demo_purchase_orders(
            store_id,
            tuple((item.ingredient_id, item.quantity) for item in request.items),
            demo_run_id=request.demo_run_id,
        )
        return DemoPurchaseOrderResponse(
            demo_run_id=request.demo_run_id,
            purchase_orders=[
                PurchaseOrderResponse(
                    purchase_order_id=item.purchase_order_id,
                    supplier_id=item.supplier_id,
                    ingredient_id=item.ingredient_id,
                    ordered_quantity=str(item.ordered_quantity),
                    unit=item.unit,
                    ordered_at=item.ordered_at,
                    expected_at=item.expected_at,
                    status=item.status,
                    received_at=item.received_at,
                )
                for item in purchase_orders
            ],
        )

    @router.post(
        "/stores/{store_id}/orders",
        response_model=OrderResponse,
        status_code=201,
        responses={
            **errors,
            500: {"model": ErrorResponse},
            503: {"model": ErrorResponse},
        },
        summary="Create a confirmed Store order and apply its inventory effects",
    )
    def create_order(
        store_id: str,
        request: CreateOrderRequest,
        idempotency_key: Annotated[
            str | None,
            Header(alias="Idempotency-Key", min_length=1, max_length=128),
        ] = None,
    ) -> OrderResponse:
        if isinstance(service, PostgresOperationalMutationService):
            order = service.create_order(
                store_id,
                tuple((item.menu_id, item.quantity) for item in request.items),
                idempotency_key=idempotency_key,
            )
        elif isinstance(service, OperationalStateService):
            # File mode intentionally retains its pre-D7-D non-idempotent behavior.
            order = service.create_order(
                store_id, tuple((item.menu_id, item.quantity) for item in request.items)
            )
        else:
            raise RuntimeError("configured service does not support mutations")
        return OrderResponse(
            order_id=order.order_id,
            store_id=order.store_id,
            items=[
                OrderItemResponse(
                    menu_id=item.menu_id,
                    quantity=item.quantity,
                    unit_price=item.unit_price,
                )
                for item in order.items
            ],
            total_amount=order.total_amount,
            created_at=order.created_at,
            status=order.status,
        )

    @router.post(
        "/stores/{store_id}/purchase-orders/{purchase_order_id}/receive",
        response_model=ReceiptResponse,
        responses={
            **errors,
            500: {"model": ErrorResponse},
            503: {"model": ErrorResponse},
        },
        summary="Manually receive one full ordered purchase order",
        description=(
            "Receives the full ordered quantity. Receipt may be recorded before "
            "the purchase order expected_at ETA."
        ),
    )
    def receive_purchase_order(
        store_id: str, purchase_order_id: str
    ) -> ReceiptResponse:
        if not isinstance(
            service, (OperationalStateService, PostgresOperationalMutationService)
        ):
            raise RuntimeError("configured service does not support mutations")
        receipt = service.receive_purchase_order(store_id, purchase_order_id)
        return ReceiptResponse(
            purchase_order_id=receipt.purchase_order_id,
            store_id=receipt.store_id,
            status=receipt.status,
            received_quantity=str(receipt.received_quantity),
            received_at=receipt.received_at,
            remaining_quantity=str(receipt.remaining_quantity),
        )

    return router
