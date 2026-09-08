"""Store-scoped operational queries plus order and receipt transactions."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from backend.app.events import EventPublisher
from backend.app.master_data import BackendMasterData, Store, StoreMenu
from backend.app.state import (
    OrderStatus,
    PurchaseOrderStatus,
    RuntimeInventory,
    RuntimeOrder,
    RuntimeOrderItem,
    RuntimePurchaseOrder,
    RuntimeState,
    StoreInitializationStatus,
)
from backend.app.storage import FileRuntimeStore
from restaurant_contract.event import BACKEND_SOURCE, EventEnvelope


@dataclass
class OperationalApiError(Exception):
    status_code: int
    code: str
    message: str
    menu_id: str | None = None


@dataclass(frozen=True, slots=True)
class InventoryItemView:
    ingredient_id: str
    ingredient_name: str
    quantity: Decimal
    unit: str


@dataclass(frozen=True, slots=True)
class MenuAvailabilityView:
    menu_id: str
    name: str
    unit_price: int
    available: bool


@dataclass(frozen=True, slots=True)
class PurchaseOrderView:
    purchase_order_id: str
    supplier_id: str
    ingredient_id: str
    ordered_quantity: Decimal
    unit: str
    ordered_at: datetime
    expected_at: datetime
    status: PurchaseOrderStatus
    received_at: datetime | None


@dataclass(frozen=True, slots=True)
class OrderItemView:
    menu_id: str
    quantity: int
    unit_price: int


@dataclass(frozen=True, slots=True)
class OrderView:
    order_id: str
    store_id: str
    items: tuple[OrderItemView, ...]
    total_amount: int
    created_at: datetime
    status: OrderStatus


@dataclass(frozen=True, slots=True)
class _CommittedOrder:
    order: OrderView
    events: tuple[EventEnvelope, ...]


@dataclass(frozen=True, slots=True)
class ReceiptView:
    purchase_order_id: str
    store_id: str
    status: PurchaseOrderStatus
    received_quantity: Decimal
    received_at: datetime
    remaining_quantity: Decimal


@dataclass(frozen=True, slots=True)
class _CommittedReceipt:
    receipt: ReceiptView
    events: tuple[EventEnvelope, ...]


class OperationalStateService:
    """Use one Store-scoped boundary for reads and mutable order transactions."""

    def __init__(
        self,
        master_data: BackendMasterData,
        runtime_store: FileRuntimeStore,
        publisher: EventPublisher | None = None,
        now: Callable[[], datetime] | None = None,
        id_factory: Callable[[], str] | None = None,
        run_id: str = "backend",
    ) -> None:
        self._master_data = master_data
        self._runtime_store = runtime_store
        self._publisher = publisher
        self._now = now or (lambda: datetime.now(UTC))
        self._id_factory = id_factory or (lambda: str(uuid4()))
        self._run_id = run_id
        self._stores = {store.store_id: store for store in master_data.stores}
        self._menus = {menu.menu_id: menu for menu in master_data.menus}
        self._ingredients = {
            ingredient.ingredient_id: ingredient
            for ingredient in master_data.ingredients
        }
        self._lead_time_days = {
            item.supplier_id: item.lead_time_days
            for item in master_data.suppliers
        }
        self._recipes_by_menu: dict[str, tuple[tuple[str, Decimal], ...]] = {}
        for recipe in master_data.recipes:
            self._recipes_by_menu.setdefault(recipe.menu_id, ())
            self._recipes_by_menu[recipe.menu_id] += (
                (recipe.ingredient_id, recipe.quantity),
            )

    def master_data_for_realtime(self) -> BackendMasterData:
        """Return Stable Master Data without exposing operational state."""
        return self._master_data

    def initialization_status(self, store_id: str) -> StoreInitializationStatus:
        return self._runtime_store.load().status_for(store_id)

    def inventory_for(self, store_id: str) -> tuple[InventoryItemView, ...]:
        state = self._validated_state(store_id)
        return tuple(
            InventoryItemView(
                item.ingredient_id,
                self._ingredients[item.ingredient_id].name,
                item.quantity,
                item.unit,
            )
            for item in sorted(
                (item for item in state.inventory if item.store_id == store_id),
                key=lambda item: item.ingredient_id,
            )
        )

    def menu_availability_for(self, store_id: str) -> tuple[MenuAvailabilityView, ...]:
        state = self._validated_state(store_id)
        balances = self._balances_for(state, store_id)
        return tuple(
            MenuAvailabilityView(
                item.menu_id,
                self._menus[item.menu_id].name,
                item.unit_price,
                self._is_available(item.menu_id, balances, 1),
            )
            for item in self._active_store_menus(store_id)
        )

    def purchase_orders_for(
        self,
        store_id: str,
        status: PurchaseOrderStatus | None = None,
        ingredient_ids: tuple[str, ...] | None = None,
        latest: bool = False,
    ) -> tuple[PurchaseOrderView, ...]:
        state = self._validated_state(store_id)
        records = [
            item
            for item in state.purchase_orders
            if item.store_id == store_id
            and (status is None or item.status is status)
            and (ingredient_ids is None or item.ingredient_id in ingredient_ids)
        ]
        if latest:
            latest_by_ingredient = {}
            for item in records:
                current = latest_by_ingredient.get(item.ingredient_id)
                if current is None or (
                    item.ordered_at,
                    item.purchase_order_id,
                ) > (current.ordered_at, current.purchase_order_id):
                    latest_by_ingredient[item.ingredient_id] = item
            records = list(latest_by_ingredient.values())
        return tuple(
            PurchaseOrderView(
                item.purchase_order_id,
                item.supplier_id,
                item.ingredient_id,
                item.ordered_quantity,
                item.unit,
                item.ordered_at,
                item.expected_at,
                item.status,
                item.received_at,
            )
            for item in sorted(
                records,
                key=lambda item: (item.expected_at, item.purchase_order_id),
            )
        )

    def create_order(
        self, store_id: str, items: tuple[tuple[str, int], ...]
    ) -> OrderView:
        """Commit one fully validated order, then publish its resulting events."""
        if not items or len({menu_id for menu_id, _ in items}) != len(items):
            raise OperationalApiError(
                422,
                "INVALID_ORDER_ITEMS",
                "order items must be non-empty and have distinct menus",
            )
        self._validate_store(store_id)
        store_menus = tuple(
            self._active_store_menu(store_id, menu_id) for menu_id, _ in items
        )
        transaction_time = self._now()
        committed = self._runtime_store.update(
            lambda state: self._create_order_in_state(
                state, store_id, store_menus, items, transaction_time
            )
        )
        if not isinstance(committed, _CommittedOrder):
            raise RuntimeError("runtime store returned an invalid order transaction")
        self._publish_after_commit(committed.events)
        return committed.order

    def receive_purchase_order(
        self, store_id: str, purchase_order_id: str
    ) -> ReceiptView:
        """Atomically receive one full ORDERED PO, then publish its Event."""
        self._validate_store(store_id)
        transaction_time = self._now()
        committed = self._runtime_store.update(
            lambda state: self._receive_purchase_order_in_state(
                state, store_id, purchase_order_id, transaction_time
            )
        )
        if not isinstance(committed, _CommittedReceipt):
            raise RuntimeError("runtime store returned an invalid receipt transaction")
        self._publish_after_commit(committed.events)
        return committed.receipt

    def _create_order_in_state(
        self,
        state: RuntimeState,
        store_id: str,
        store_menus: tuple[StoreMenu, ...],
        items: tuple[tuple[str, int], ...],
        transaction_time: datetime,
    ) -> tuple[RuntimeState, _CommittedOrder]:
        self._assert_initialized(state, store_id)
        requirements = self._requirements_for_items(store_id, store_menus, items)
        balances = self._balances_for(state, store_id)
        if any(
            balances.get(ingredient_id, Decimal("0")) < required_quantity
            for ingredient_id, required_quantity in requirements
        ):
            raise OperationalApiError(
                409,
                "INSUFFICIENT_INVENTORY",
                "order cannot be fulfilled with current inventory",
            )

        order = RuntimeOrder(
            self._id_factory(),
            store_id,
            tuple(
                RuntimeOrderItem(menu.menu_id, quantity, menu.unit_price)
                for menu, (_, quantity) in zip(store_menus, items, strict=True)
            ),
            sum(
                menu.unit_price * quantity
                for menu, (_, quantity) in zip(store_menus, items, strict=True)
            ),
            transaction_time,
            OrderStatus.CONFIRMED,
        )
        updated_inventory, consumption_events = self._consume_inventory(
            state.inventory, requirements, order
        )
        updated_state = RuntimeState(
            state.runtime_schema_version,
            state.bootstrapped_at,
            state.bootstrap_source,
            state.source_snapshot_at,
            state.source_snapshot_run_id,
            updated_inventory,
            state.inventory_policies,
            state.purchase_orders,
            (*state.orders, order),
            state.store_initialization_status,
        )
        updated_state, purchase_order_events = self._evaluate_reorders(
            updated_state, store_id, transaction_time
        )
        order_event = self._order_created_event(order)
        events = (order_event, *consumption_events, *purchase_order_events)
        return (
            updated_state,
            _CommittedOrder(
                OrderView(
                    order.order_id,
                    order.store_id,
                    tuple(
                        OrderItemView(item.menu_id, item.quantity, item.unit_price)
                        for item in order.items
                    ),
                    order.total_amount,
                    order.created_at,
                    order.status,
                ),
                events,
            ),
        )

    def _receive_purchase_order_in_state(
        self,
        state: RuntimeState,
        store_id: str,
        purchase_order_id: str,
        transaction_time: datetime,
    ) -> tuple[RuntimeState, _CommittedReceipt]:
        self._assert_initialized(state, store_id)
        purchase_order = self._purchase_order_for_receipt(
            state, store_id, purchase_order_id
        )
        if purchase_order.status is PurchaseOrderStatus.RECEIVED:
            raise OperationalApiError(
                409,
                "PURCHASE_ORDER_ALREADY_RECEIVED",
                f"{purchase_order_id} has already been received",
            )
        inventory_item = self._inventory_item(
            state, store_id, purchase_order.ingredient_id
        )
        if inventory_item.unit != purchase_order.unit:
            raise OperationalApiError(
                409,
                "INVENTORY_UNIT_MISMATCH",
                f"{purchase_order_id} unit does not match the inventory balance",
            )
        remaining_quantity = inventory_item.quantity + purchase_order.ordered_quantity
        updated_inventory = tuple(
            RuntimeInventory(
                item.store_id,
                item.ingredient_id,
                remaining_quantity,
                item.unit,
                item.version + 1,
            )
            if item is inventory_item
            else item
            for item in state.inventory
        )
        received_purchase_order = RuntimePurchaseOrder(
            purchase_order.purchase_order_id,
            purchase_order.store_id,
            purchase_order.supplier_id,
            purchase_order.ingredient_id,
            purchase_order.ordered_quantity,
            purchase_order.unit,
            purchase_order.ordered_at,
            purchase_order.expected_at,
            purchase_order.run_id,
            PurchaseOrderStatus.RECEIVED,
            transaction_time,
            purchase_order.version + 1,
        )
        updated_purchase_orders = tuple(
            received_purchase_order
            if item.purchase_order_id == purchase_order.purchase_order_id
            else item
            for item in state.purchase_orders
        )
        updated_state = RuntimeState(
            state.runtime_schema_version,
            state.bootstrapped_at,
            state.bootstrap_source,
            state.source_snapshot_at,
            state.source_snapshot_run_id,
            updated_inventory,
            state.inventory_policies,
            updated_purchase_orders,
            state.orders,
            state.store_initialization_status,
        )
        receipt = ReceiptView(
            purchase_order.purchase_order_id,
            store_id,
            PurchaseOrderStatus.RECEIVED,
            purchase_order.ordered_quantity,
            transaction_time,
            remaining_quantity,
        )
        event = self._inventory_received_event(
            purchase_order,
            transaction_time,
            remaining_quantity,
            inventory_item.version + 1,
        )
        return updated_state, _CommittedReceipt(receipt, (event,))

    def _consume_inventory(
        self,
        inventory: tuple[RuntimeInventory, ...],
        requirements: tuple[tuple[str, Decimal], ...],
        order: RuntimeOrder,
    ) -> tuple[tuple[RuntimeInventory, ...], tuple[EventEnvelope, ...]]:
        required_by_ingredient = dict(requirements)
        updated_inventory = tuple(
            RuntimeInventory(
                item.store_id,
                item.ingredient_id,
                item.quantity - required_by_ingredient[item.ingredient_id],
                item.unit,
                item.version + 1,
            )
            if item.store_id == order.store_id
            and item.ingredient_id in required_by_ingredient
            else item
            for item in inventory
        )
        remaining = {
            item.ingredient_id: item.quantity
            for item in updated_inventory
            if item.store_id == order.store_id
        }
        events = tuple(
            EventEnvelope(
                "1.0",
                self._id_factory(),
                "inventory_consumed",
                "restaurant",
                BACKEND_SOURCE,
                order.created_at,
                self._run_id,
                {
                    "store_id": order.store_id,
                    "order_id": order.order_id,
                    "ingredient_id": ingredient_id,
                    "consumed_quantity": consumed_quantity,
                    "unit": self._ingredients[ingredient_id].unit,
                    "remaining_quantity": remaining[ingredient_id],
                    "inventory_sequence": next(
                        item.version
                        for item in updated_inventory
                        if item.store_id == order.store_id
                        and item.ingredient_id == ingredient_id
                    ),
                },
            )
            for ingredient_id, consumed_quantity in requirements
        )
        return updated_inventory, events

    def _evaluate_reorders(
        self, state: RuntimeState, store_id: str, now: datetime
    ) -> tuple[RuntimeState, tuple[EventEnvelope, ...]]:
        balances = self._balances_for(state, store_id)
        pending = {
            (item.store_id, item.ingredient_id)
            for item in state.purchase_orders
            if item.status is PurchaseOrderStatus.ORDERED
        }
        new_orders: list[RuntimePurchaseOrder] = []
        events: list[EventEnvelope] = []
        for policy in sorted(
            (item for item in state.inventory_policies if item.store_id == store_id),
            key=lambda item: item.ingredient_id,
        ):
            current_quantity = balances.get(policy.ingredient_id)
            if (
                current_quantity is None
                or current_quantity > policy.reorder_point
                or (store_id, policy.ingredient_id) in pending
            ):
                continue
            ingredient = self._ingredients[policy.ingredient_id]
            purchase_order = RuntimePurchaseOrder(
                self._id_factory(),
                store_id,
                ingredient.supplier_id,
                ingredient.ingredient_id,
                policy.target_quantity - current_quantity,
                ingredient.unit,
                now,
                now + timedelta(days=self._lead_time_days[ingredient.supplier_id]),
                self._run_id,
                PurchaseOrderStatus.ORDERED,
            )
            new_orders.append(purchase_order)
            events.append(self._purchase_order_created_event(purchase_order, now))
        if not new_orders:
            return state, tuple(events)
        return (
            RuntimeState(
                state.runtime_schema_version,
                state.bootstrapped_at,
                state.bootstrap_source,
                state.source_snapshot_at,
                state.source_snapshot_run_id,
                state.inventory,
                state.inventory_policies,
                (*state.purchase_orders, *new_orders),
                state.orders,
                state.store_initialization_status,
            ),
            tuple(events),
        )

    def _validated_state(self, store_id: str) -> RuntimeState:
        self._validate_store(store_id)
        state = self._runtime_store.load()
        self._assert_initialized(state, store_id)
        return state

    def _purchase_order_for_receipt(
        self, state: RuntimeState, store_id: str, purchase_order_id: str
    ) -> RuntimePurchaseOrder:
        for purchase_order in state.purchase_orders:
            if purchase_order.purchase_order_id == purchase_order_id:
                if purchase_order.store_id == store_id:
                    return purchase_order
                break
        raise OperationalApiError(
            404,
            "PURCHASE_ORDER_NOT_FOUND",
            f"{purchase_order_id} does not exist for {store_id}",
        )

    @staticmethod
    def _inventory_item(
        state: RuntimeState, store_id: str, ingredient_id: str
    ) -> RuntimeInventory:
        for item in state.inventory:
            if item.store_id == store_id and item.ingredient_id == ingredient_id:
                return item
        raise OperationalApiError(
            409,
            "INVENTORY_BALANCE_NOT_FOUND",
            f"{ingredient_id} has no inventory balance for {store_id}",
        )

    def _validate_store(self, store_id: str) -> None:
        store = self._store(store_id)
        if not store.is_active:
            raise OperationalApiError(409, "STORE_INACTIVE", f"{store_id} is inactive")

    def _assert_initialized(self, state: RuntimeState, store_id: str) -> None:
        if state.status_for(store_id) is StoreInitializationStatus.NOT_INITIALIZED:
            raise OperationalApiError(
                409,
                "STORE_NOT_INITIALIZED",
                f"{store_id} has no operational state",
            )

    def _active_store_menu(self, store_id: str, menu_id: str) -> StoreMenu:
        for store_menu in self._master_data.store_menus:
            if store_menu.store_id == store_id and store_menu.menu_id == menu_id:
                if store_menu.is_active:
                    return store_menu
                break
        raise OperationalApiError(
            409,
            "MENU_NOT_AVAILABLE",
            f"{menu_id} is not an active menu for {store_id}",
            menu_id,
        )

    def _active_store_menus(self, store_id: str) -> tuple[StoreMenu, ...]:
        return tuple(
            sorted(
                (
                    item
                    for item in self._master_data.store_menus
                    if item.store_id == store_id and item.is_active
                ),
                key=lambda item: item.menu_id,
            )
        )

    def _requirements_for_items(
        self,
        store_id: str,
        store_menus: tuple[StoreMenu, ...],
        items: tuple[tuple[str, int], ...],
    ) -> tuple[tuple[str, Decimal], ...]:
        requirements: dict[str, Decimal] = {}
        for menu, (_, quantity) in zip(store_menus, items, strict=True):
            for ingredient_id, recipe_quantity in self._recipes_by_menu[menu.menu_id]:
                requirements[ingredient_id] = (
                    requirements.get(ingredient_id, Decimal("0"))
                    + recipe_quantity * quantity
                )
        return tuple(sorted(requirements.items()))

    def _is_available(
        self, menu_id: str, balances: dict[str, Decimal], quantity: int
    ) -> bool:
        return all(
            balances.get(ingredient_id, Decimal("0")) >= recipe_quantity * quantity
            for ingredient_id, recipe_quantity in self._recipes_by_menu[menu_id]
        )

    @staticmethod
    def _balances_for(state: RuntimeState, store_id: str) -> dict[str, Decimal]:
        return {
            item.ingredient_id: item.quantity
            for item in state.inventory
            if item.store_id == store_id
        }

    def _store(self, store_id: str) -> Store:
        try:
            return self._stores[store_id]
        except KeyError as error:
            raise OperationalApiError(
                404,
                "STORE_NOT_FOUND",
                f"{store_id} does not exist",
            ) from error

    def _order_created_event(self, order: RuntimeOrder) -> EventEnvelope:
        return EventEnvelope(
            "1.0",
            self._id_factory(),
            "order_created",
            "restaurant",
            BACKEND_SOURCE,
            order.created_at,
            self._run_id,
            {
                "order_id": order.order_id,
                "store_id": order.store_id,
                "items": [
                    {
                        "menu_id": item.menu_id,
                        "quantity": item.quantity,
                        "unit_price": item.unit_price,
                    }
                    for item in order.items
                ],
                "total_amount": order.total_amount,
            },
        )

    def _purchase_order_created_event(
        self, purchase_order: RuntimePurchaseOrder, occurred_at: datetime
    ) -> EventEnvelope:
        return EventEnvelope(
            "1.0",
            purchase_order.purchase_order_id,
            "purchase_order_created",
            "restaurant",
            BACKEND_SOURCE,
            occurred_at,
            self._run_id,
            {
                "purchase_order_id": purchase_order.purchase_order_id,
                "store_id": purchase_order.store_id,
                "supplier_id": purchase_order.supplier_id,
                "ingredient_id": purchase_order.ingredient_id,
                "ordered_quantity": purchase_order.ordered_quantity,
                "unit": purchase_order.unit,
                "expected_at": purchase_order.expected_at,
                "purchase_order_sequence": purchase_order.version,
            },
        )

    def _inventory_received_event(
        self,
        purchase_order: RuntimePurchaseOrder,
        occurred_at: datetime,
        remaining_quantity: Decimal,
        inventory_sequence: int,
    ) -> EventEnvelope:
        return EventEnvelope(
            "1.0",
            self._id_factory(),
            "inventory_received",
            "restaurant",
            BACKEND_SOURCE,
            occurred_at,
            self._run_id,
            {
                "purchase_order_id": purchase_order.purchase_order_id,
                "store_id": purchase_order.store_id,
                "supplier_id": purchase_order.supplier_id,
                "ingredient_id": purchase_order.ingredient_id,
                "received_quantity": purchase_order.ordered_quantity,
                "unit": purchase_order.unit,
                "remaining_quantity": remaining_quantity,
                "inventory_sequence": inventory_sequence,
                "purchase_order_sequence": purchase_order.version + 1,
            },
        )

    def _publish_after_commit(
        self, events: tuple[EventEnvelope, ...], menu_id: str | None = None
    ) -> None:
        if self._publisher is None:
            return
        try:
            self._publisher.publish(events)
        except Exception as error:
            raise OperationalApiError(
                500,
                "EVENT_PUBLISH_FAILED",
                (
                    "operational state committed but event publishing failed; "
                    "retry is unsafe"
                ),
                menu_id,
            ) from error
