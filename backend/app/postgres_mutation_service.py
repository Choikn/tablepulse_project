"""PostgreSQL Order, receipt, idempotency, and outbox transactions."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from uuid import uuid4

from backend.app.db_models import (
    IdempotencyRequestRecord,
    InventoryMovementRecord,
    InventoryPolicyRecord,
    InventoryRecord,
    OrderItemRecord,
    OrderRecord,
    OutboxEventRecord,
    PurchaseOrderRecord,
)
from backend.app.master_data import BackendMasterData, StoreMenu
from backend.app.postgres_read_service import PostgresOperationalReadService
from backend.app.service import (
    OperationalApiError,
    OrderItemView,
    OrderView,
    PurchaseOrderView,
    ReceiptView,
)
from backend.app.state import OrderStatus, PurchaseOrderStatus
from restaurant_contract.event import BACKEND_SOURCE, EventEnvelope
from restaurant_contract.validator import restaurant_contract
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker


class PostgresOperationalMutationService(PostgresOperationalReadService):
    """Commit State, ledger, and outbox rows without direct external publishing."""

    def __init__(
        self,
        master_data: BackendMasterData,
        session_factory: sessionmaker[Session],
        now: Callable[[], datetime] | None = None,
        id_factory: Callable[[], str] | None = None,
        run_id: str = "backend",
    ) -> None:
        super().__init__(master_data, session_factory)
        self._now = now or (lambda: datetime.now(UTC))
        self._id_factory = id_factory or (lambda: str(uuid4()))
        self._run_id = run_id
        self._lead_time_days = {
            item.supplier_id: item.lead_time_days
            for item in master_data.suppliers
        }

    def create_order(
        self,
        store_id: str,
        items: tuple[tuple[str, int], ...],
        *,
        idempotency_key: str | None = None,
    ) -> OrderView:
        if not items or len({menu_id for menu_id, _ in items}) != len(items):
            raise OperationalApiError(
                422, "INVALID_ORDER_ITEMS", "items must be unique"
            )
        transaction_time = self._now()
        with self._session_factory.begin() as session:
            reservation: IdempotencyRequestRecord | None = None
            if idempotency_key is not None:
                fingerprint = _order_request_fingerprint(items)
                reservation_or_replay = self._reserve_or_replay_order(
                    session,
                    store_id,
                    idempotency_key,
                    fingerprint,
                    transaction_time,
                )
                if isinstance(reservation_or_replay, OrderView):
                    return reservation_or_replay
                reservation = reservation_or_replay
            self._validate_store(session, store_id)
            store_menus = tuple(
                self._active_store_menu(store_id, menu_id) for menu_id, _ in items
            )
            requirements = self._requirements_for_items(store_menus, items)
            inventory_records = self._locked_inventory_records(
                session,
                store_id,
                tuple(ingredient_id for ingredient_id, _ in requirements),
            )
            self._assert_sufficient_inventory(requirements, inventory_records, "order")
            total_amount = sum(
                store_menu.unit_price * quantity
                for store_menu, (_, quantity) in zip(store_menus, items, strict=True)
            )
            order = OrderRecord(
                order_id=self._id_factory(),
                store_id=store_id,
                total_amount=total_amount,
                created_at=transaction_time,
                status=OrderStatus.CONFIRMED.value,
            )
            session.add(order)
            # The completed idempotency row has an operational FK to this Order.
            # Flush its INSERT before assigning reservation.order_id below.
            session.flush()
            session.add_all(
                OrderItemRecord(
                    order_item_id=uuid4(),
                    order_id=order.order_id,
                    menu_id=store_menu.menu_id,
                    quantity=quantity,
                    unit_price=store_menu.unit_price,
                )
                for store_menu, (_, quantity) in zip(store_menus, items, strict=True)
            )
            by_ingredient = {
                record.ingredient_id: record for record in inventory_records
            }
            for ingredient_id, consumed_quantity in requirements:
                inventory = by_ingredient[ingredient_id]
                inventory.quantity -= consumed_quantity
                inventory.version += 1
                session.add(
                    InventoryMovementRecord(
                        movement_id=uuid4(),
                        store_id=store_id,
                        ingredient_id=ingredient_id,
                        movement_type="SALE_CONSUMPTION",
                        quantity_delta=-consumed_quantity,
                        unit=inventory.unit,
                        reference_type="ORDER",
                        reference_id=order.order_id,
                        occurred_at=transaction_time,
                        created_at=transaction_time,
                    )
                )
            created_purchase_orders = self._evaluate_reorders(
                session,
                store_id,
                by_ingredient,
                transaction_time,
            )
            self._queue_outbox_events(
                session,
                (
                    (
                        self._order_created_event(
                            order, store_menus, items, transaction_time
                        ),
                        "ORDER",
                        order.order_id,
                    ),
                    *(
                        (
                            self._inventory_consumed_event(
                                order,
                                by_ingredient[ingredient_id],
                                ingredient_id,
                                consumed_quantity,
                                by_ingredient[ingredient_id].version,
                                transaction_time,
                            ),
                            "ORDER",
                            order.order_id,
                        )
                        for ingredient_id, consumed_quantity in requirements
                    ),
                    *(
                        (
                            self._purchase_order_created_event(
                                purchase_order, transaction_time
                            ),
                            "PURCHASE_ORDER",
                            purchase_order.purchase_order_id,
                        )
                        for purchase_order in created_purchase_orders
                    ),
                ),
                transaction_time,
            )
            result = OrderView(
                order.order_id,
                order.store_id,
                tuple(
                    OrderItemView(store_menu.menu_id, quantity, store_menu.unit_price)
                    for store_menu, (_, quantity) in zip(
                        store_menus, items, strict=True
                    )
                ),
                order.total_amount,
                order.created_at,
                OrderStatus.CONFIRMED,
            )
            if reservation is not None:
                reservation.order_id = order.order_id
                reservation.status = "COMPLETED"
                reservation.completed_at = transaction_time
        return result

    def _reserve_or_replay_order(
        self,
        session: Session,
        store_id: str,
        idempotency_key: str,
        fingerprint: str,
        transaction_time: datetime,
    ) -> IdempotencyRequestRecord | OrderView:
        existing = self._locked_idempotency_request(session, store_id, idempotency_key)
        if existing is not None:
            return self._replay_order(existing, fingerprint, session)
        try:
            with session.begin_nested():
                reservation = IdempotencyRequestRecord(
                    store_id=store_id,
                    idempotency_key=idempotency_key,
                    request_fingerprint=fingerprint,
                    status="IN_PROGRESS",
                    created_at=transaction_time,
                )
                session.add(reservation)
                session.flush()
        except IntegrityError as error:
            constraint_name = getattr(
                getattr(error.orig, "diag", None), "constraint_name", None
            )
            if constraint_name != "idempotency_requests_pkey":
                raise
            existing = self._locked_idempotency_request(
                session, store_id, idempotency_key
            )
            if existing is None:
                raise RuntimeError(
                    "idempotency reservation disappeared after conflict"
                ) from error
            return self._replay_order(existing, fingerprint, session)
        return reservation

    @staticmethod
    def _locked_idempotency_request(
        session: Session, store_id: str, idempotency_key: str
    ) -> IdempotencyRequestRecord | None:
        return session.scalar(
            select(IdempotencyRequestRecord)
            .where(
                IdempotencyRequestRecord.store_id == store_id,
                IdempotencyRequestRecord.idempotency_key == idempotency_key,
            )
            .with_for_update()
        )

    def _replay_order(
        self,
        request: IdempotencyRequestRecord,
        fingerprint: str,
        session: Session,
    ) -> OrderView:
        if request.request_fingerprint != fingerprint:
            raise OperationalApiError(
                409,
                "IDEMPOTENCY_KEY_REUSED",
                "Idempotency-Key was already used with a different order request",
            )
        if request.status != "COMPLETED" or request.order_id is None:
            raise RuntimeError("completed idempotency request has no order result")
        order = session.get(OrderRecord, request.order_id)
        if order is None:
            raise RuntimeError("idempotency request references a missing order")
        order_items = session.scalars(
            select(OrderItemRecord)
            .where(OrderItemRecord.order_id == order.order_id)
            .order_by(OrderItemRecord.menu_id)
        ).all()
        return OrderView(
            order.order_id,
            order.store_id,
            tuple(
                OrderItemView(item.menu_id, item.quantity, item.unit_price)
                for item in order_items
            ),
            order.total_amount,
            order.created_at.astimezone(self._now().tzinfo),
            OrderStatus(order.status),
        )

    def receive_purchase_order(
        self, store_id: str, purchase_order_id: str
    ) -> ReceiptView:
        transaction_time = self._now()
        with self._session_factory.begin() as session:
            self._validate_store(session, store_id)
            purchase_order = session.scalar(
                select(PurchaseOrderRecord)
                .where(
                    PurchaseOrderRecord.purchase_order_id == purchase_order_id,
                    PurchaseOrderRecord.store_id == store_id,
                )
                .with_for_update()
            )
            if purchase_order is None:
                raise OperationalApiError(
                    404,
                    "PURCHASE_ORDER_NOT_FOUND",
                    f"{purchase_order_id} does not exist for {store_id}",
                )
            if purchase_order.status == PurchaseOrderStatus.RECEIVED.value:
                raise OperationalApiError(
                    409,
                    "PURCHASE_ORDER_ALREADY_RECEIVED",
                    f"{purchase_order_id} has already been received",
                )
            inventory = session.scalar(
                select(InventoryRecord)
                .where(
                    InventoryRecord.store_id == store_id,
                    InventoryRecord.ingredient_id == purchase_order.ingredient_id,
                )
                .with_for_update()
            )
            if inventory is None:
                raise OperationalApiError(
                    409,
                    "INVENTORY_BALANCE_NOT_FOUND",
                    (
                        f"{purchase_order.ingredient_id} has no inventory balance "
                        f"for {store_id}"
                    ),
                )
            if inventory.unit != purchase_order.unit:
                raise OperationalApiError(
                    409,
                    "INVENTORY_UNIT_MISMATCH",
                    f"{purchase_order_id} unit does not match the inventory balance",
                )
            inventory.quantity += purchase_order.ordered_quantity
            inventory.version += 1
            purchase_order.status = PurchaseOrderStatus.RECEIVED.value
            purchase_order.received_at = transaction_time
            purchase_order.version += 1
            session.add(
                InventoryMovementRecord(
                    movement_id=uuid4(),
                    store_id=store_id,
                    ingredient_id=purchase_order.ingredient_id,
                    movement_type="RECEIPT",
                    quantity_delta=purchase_order.ordered_quantity,
                    unit=purchase_order.unit,
                    reference_type="PURCHASE_ORDER",
                    reference_id=purchase_order.purchase_order_id,
                    occurred_at=transaction_time,
                    created_at=transaction_time,
                )
            )
            self._queue_outbox_events(
                session,
                (
                    (
                        self._inventory_received_event(
                            purchase_order, inventory, transaction_time
                        ),
                        "PURCHASE_ORDER",
                        purchase_order.purchase_order_id,
                    ),
                ),
                transaction_time,
            )
            result = ReceiptView(
                purchase_order.purchase_order_id,
                store_id,
                PurchaseOrderStatus.RECEIVED,
                purchase_order.ordered_quantity,
                transaction_time,
                inventory.quantity,
            )
        return result

    def create_demo_purchase_orders(
        self,
        store_id: str,
        items: tuple[tuple[str, Decimal], ...],
        *,
        demo_run_id: str,
    ) -> tuple[PurchaseOrderView, ...]:
        """Create idempotent demo replenishment POs through the normal outbox path.

        This is intentionally a narrow application-service entry point.  It does
        not mutate inventory; callers must use ``receive_purchase_order`` to
        produce the normal inventory-received event.
        """
        if not items or len({ingredient_id for ingredient_id, _ in items}) != len(
            items
        ):
            raise OperationalApiError(
                422, "INVALID_PURCHASE_ORDER_ITEMS", "items must be unique"
            )
        if not demo_run_id.strip():
            raise OperationalApiError(
                422, "INVALID_DEMO_RUN_ID", "demo_run_id is required"
            )
        transaction_time = self._now()
        with self._session_factory.begin() as session:
            self._validate_store(session, store_id)
            existing = {
                row.ingredient_id: row
                for row in session.scalars(
                    select(PurchaseOrderRecord).where(
                        PurchaseOrderRecord.store_id == store_id,
                        PurchaseOrderRecord.run_id == demo_run_id,
                        PurchaseOrderRecord.ingredient_id.in_(
                            tuple(ingredient_id for ingredient_id, _ in items)
                        ),
                    )
                )
            }
            result: list[PurchaseOrderRecord] = []
            new_events: list[tuple[EventEnvelope, str, str]] = []
            for ingredient_id, quantity in items:
                ingredient = self._ingredients.get(ingredient_id)
                if ingredient is None:
                    raise OperationalApiError(
                        409,
                        "INGREDIENT_NOT_FOUND",
                        f"{ingredient_id} does not exist",
                    )
                previous = existing.get(ingredient_id)
                if previous is not None:
                    if previous.ordered_quantity != quantity:
                        raise OperationalApiError(
                            409,
                            "DEMO_RUN_ID_REUSED",
                            f"{demo_run_id} already used with a different quantity",
                        )
                    result.append(previous)
                    continue
                purchase_order = PurchaseOrderRecord(
                    purchase_order_id=(
                        f"DEMO-{sha256(f'{store_id}:{demo_run_id}:{ingredient_id}'.encode()).hexdigest()}"
                    ),
                    store_id=store_id,
                    supplier_id=ingredient.supplier_id,
                    ingredient_id=ingredient_id,
                    ordered_quantity=quantity,
                    unit=ingredient.unit,
                    ordered_at=transaction_time,
                    expected_at=transaction_time
                    + timedelta(days=self._lead_time_days[ingredient.supplier_id]),
                    run_id=demo_run_id,
                    status=PurchaseOrderStatus.ORDERED.value,
                )
                if not self._insert_pending_purchase_order(session, purchase_order):
                    raise OperationalApiError(
                        409,
                        "PURCHASE_ORDER_ALREADY_PENDING",
                        f"{ingredient_id} already has a pending purchase order",
                    )
                result.append(purchase_order)
                new_events.append(
                    (
                        self._purchase_order_created_event(
                            purchase_order, transaction_time
                        ),
                        "PURCHASE_ORDER",
                        purchase_order.purchase_order_id,
                    )
                )
            if new_events:
                self._queue_outbox_events(session, tuple(new_events), transaction_time)
        return tuple(
            PurchaseOrderView(
                row.purchase_order_id,
                row.supplier_id,
                row.ingredient_id,
                row.ordered_quantity,
                row.unit,
                row.ordered_at,
                row.expected_at,
                PurchaseOrderStatus(row.status),
                row.received_at,
            )
            for row in result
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

    def _requirements_for_items(
        self, store_menus: tuple[StoreMenu, ...], items: tuple[tuple[str, int], ...]
    ) -> tuple[tuple[str, Decimal], ...]:
        requirements: dict[str, Decimal] = {}
        for store_menu, (_, quantity) in zip(store_menus, items, strict=True):
            for ingredient_id, recipe_quantity in self._recipes_by_menu[
                store_menu.menu_id
            ]:
                requirements[ingredient_id] = (
                    requirements.get(ingredient_id, Decimal("0"))
                    + recipe_quantity * quantity
                )
        return tuple(sorted(requirements.items()))

    @staticmethod
    def _locked_inventory_records(
        session: Session,
        store_id: str,
        ingredient_ids: tuple[str, ...],
    ) -> tuple[InventoryRecord, ...]:
        return tuple(
            session.scalars(
                select(InventoryRecord)
                .where(
                    InventoryRecord.store_id == store_id,
                    InventoryRecord.ingredient_id.in_(ingredient_ids),
                )
                .order_by(InventoryRecord.ingredient_id)
                .with_for_update()
            )
        )

    @staticmethod
    def _assert_sufficient_inventory(
        requirements: tuple[tuple[str, Decimal], ...],
        inventory_records: tuple[InventoryRecord, ...],
        menu_id: str,
    ) -> None:
        balances = {
            record.ingredient_id: record.quantity for record in inventory_records
        }
        if any(
            balances.get(ingredient_id, Decimal("0")) < required_quantity
            for ingredient_id, required_quantity in requirements
        ):
            raise OperationalApiError(
                409,
                "INSUFFICIENT_INVENTORY",
                f"{menu_id} cannot be fulfilled with current inventory",
                menu_id,
            )

    def _evaluate_reorders(
        self,
        session: Session,
        store_id: str,
        inventory_by_ingredient: dict[str, InventoryRecord],
        transaction_time: datetime,
    ) -> tuple[PurchaseOrderRecord, ...]:
        policies = session.scalars(
            select(InventoryPolicyRecord)
            .where(InventoryPolicyRecord.store_id == store_id)
            .order_by(InventoryPolicyRecord.ingredient_id)
        ).all()
        pending_ingredients = set(
            session.scalars(
                select(PurchaseOrderRecord.ingredient_id).where(
                    PurchaseOrderRecord.store_id == store_id,
                    PurchaseOrderRecord.status == PurchaseOrderStatus.ORDERED.value,
                )
            )
        )
        created_purchase_orders: list[PurchaseOrderRecord] = []
        for policy in policies:
            inventory = inventory_by_ingredient.get(policy.ingredient_id)
            if (
                inventory is None
                or inventory.quantity > policy.reorder_point
                or policy.ingredient_id in pending_ingredients
            ):
                continue
            ingredient = self._ingredients[policy.ingredient_id]
            purchase_order = PurchaseOrderRecord(
                purchase_order_id=self._id_factory(),
                store_id=store_id,
                supplier_id=ingredient.supplier_id,
                ingredient_id=ingredient.ingredient_id,
                ordered_quantity=policy.target_quantity - inventory.quantity,
                unit=ingredient.unit,
                ordered_at=transaction_time,
                expected_at=transaction_time
                + timedelta(days=self._lead_time_days[ingredient.supplier_id]),
                run_id=self._run_id,
                status=PurchaseOrderStatus.ORDERED.value,
            )
            if self._insert_pending_purchase_order(session, purchase_order):
                pending_ingredients.add(policy.ingredient_id)
                created_purchase_orders.append(purchase_order)
        return tuple(created_purchase_orders)

    @staticmethod
    def _insert_pending_purchase_order(
        session: Session, purchase_order: PurchaseOrderRecord
    ) -> bool:
        try:
            with session.begin_nested():
                session.add(purchase_order)
                session.flush()
        except IntegrityError as error:
            constraint_name = getattr(
                getattr(error.orig, "diag", None), "constraint_name", None
            )
            if constraint_name == "uq_purchase_orders_pending_store_ingredient":
                return False
            raise
        return True

    def _order_created_event(
        self,
        order: OrderRecord,
        store_menus: tuple[StoreMenu, ...],
        items: tuple[tuple[str, int], ...],
        occurred_at: datetime,
    ) -> EventEnvelope:
        return EventEnvelope(
            "1.0",
            str(uuid4()),
            "order_created",
            "restaurant",
            BACKEND_SOURCE,
            occurred_at,
            self._run_id,
            {
                "order_id": order.order_id,
                "store_id": order.store_id,
                "items": [
                    {
                        "menu_id": store_menu.menu_id,
                        "quantity": quantity,
                        "unit_price": store_menu.unit_price,
                    }
                    for store_menu, (_, quantity) in zip(
                        store_menus, items, strict=True
                    )
                ],
                "total_amount": order.total_amount,
            },
        )

    def _inventory_consumed_event(
        self,
        order: OrderRecord,
        inventory: InventoryRecord,
        ingredient_id: str,
        consumed_quantity: Decimal,
        inventory_sequence: int,
        occurred_at: datetime,
    ) -> EventEnvelope:
        return EventEnvelope(
            "1.0",
            str(uuid4()),
            "inventory_consumed",
            "restaurant",
            BACKEND_SOURCE,
            occurred_at,
            self._run_id,
            {
                "store_id": order.store_id,
                "order_id": order.order_id,
                "ingredient_id": ingredient_id,
                "consumed_quantity": consumed_quantity,
                "unit": inventory.unit,
                "remaining_quantity": inventory.quantity,
                "inventory_sequence": inventory_sequence,
            },
        )

    def _purchase_order_created_event(
        self, purchase_order: PurchaseOrderRecord, occurred_at: datetime
    ) -> EventEnvelope:
        return EventEnvelope(
            "1.0",
            str(uuid4()),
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
        purchase_order: PurchaseOrderRecord,
        inventory: InventoryRecord,
        occurred_at: datetime,
    ) -> EventEnvelope:
        return EventEnvelope(
            "1.0",
            str(uuid4()),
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
                "remaining_quantity": inventory.quantity,
                "inventory_sequence": inventory.version,
                "purchase_order_sequence": purchase_order.version,
            },
        )

    @staticmethod
    def _queue_outbox_events(
        session: Session,
        events: tuple[tuple[EventEnvelope, str, str], ...],
        transaction_time: datetime,
    ) -> None:
        contract = restaurant_contract()
        for event, aggregate_type, aggregate_id in events:
            session.add(
                OutboxEventRecord(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    aggregate_type=aggregate_type,
                    aggregate_id=aggregate_id,
                    payload=contract.normalize(event),
                    created_at=transaction_time,
                    published_at=None,
                    attempt_count=0,
                    available_at=transaction_time,
                    locked_by=None,
                    locked_until=None,
                    last_error=None,
                )
            )


def _order_request_fingerprint(items: tuple[tuple[str, int], ...]) -> str:
    canonical_request = json.dumps(
        {
            "items": [
                {"menu_id": menu_id, "quantity": quantity}
                for menu_id, quantity in items
            ]
        },
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return sha256(canonical_request.encode("utf-8")).hexdigest()
