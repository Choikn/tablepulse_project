"""Minimal procurement flow driven by inventory policies and simulation time."""

from __future__ import annotations

import json
import random
from collections.abc import Collection, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

from restaurant_contract.event import EventEnvelope

from app.domains.restaurant.inventory import InventoryReceipt, InventoryState
from app.domains.restaurant.models import IngredientUnit, RestaurantMasterData

DEFAULT_REORDER_POLICY_PATH = (
    Path(__file__).resolve().parents[3]
    / "seeds"
    / "restaurant"
    / "reorder_policies.json"
)
DEFAULT_SUPPLIER_LEAD_TIME_PATH = (
    Path(__file__).resolve().parents[3]
    / "seeds"
    / "restaurant"
    / "supplier_lead_times.json"
)


@dataclass(frozen=True, slots=True)
class ReorderPolicy:
    store_id: str
    ingredient_id: str
    reorder_point: Decimal
    target_quantity: Decimal

    def __post_init__(self) -> None:
        if self.reorder_point < Decimal("0"):
            msg = "reorder_point must be non-negative"
            raise ValueError(msg)
        if self.target_quantity <= self.reorder_point:
            msg = "target_quantity must be greater than reorder_point"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class SupplierLeadTimePolicy:
    supplier_id: str
    lead_time_days: int

    def __post_init__(self) -> None:
        if self.lead_time_days < 0:
            msg = "lead_time_days must be non-negative"
            raise ValueError(msg)


class SupplierLeadTimeDelay(Protocol):
    """Provides deterministic additional supplier lead-time days."""

    def additional_days_at(self, supplier_id: str, simulation_time: datetime) -> int:
        """Return non-negative additional days for one new purchase order."""


@dataclass(frozen=True, slots=True)
class PurchaseOrder:
    purchase_order_id: str
    store_id: str
    supplier_id: str
    ingredient_id: str
    ordered_quantity: Decimal
    unit: IngredientUnit
    ordered_at: datetime
    expected_at: datetime
    run_id: str


class PendingPurchaseOrderState:
    """Runtime storage for orders awaiting receipt, keyed only by PO identity."""

    def __init__(self) -> None:
        self._orders: dict[str, PurchaseOrder] = {}

    def add(self, purchase_order: PurchaseOrder) -> None:
        if purchase_order.purchase_order_id in self._orders:
            msg = f"duplicate purchase order: {purchase_order.purchase_order_id}"
            raise ValueError(msg)
        self._orders[purchase_order.purchase_order_id] = purchase_order

    def has_pending(self, store_id: str, ingredient_id: str) -> bool:
        return any(
            order.store_id == store_id and order.ingredient_id == ingredient_id
            for order in self._orders.values()
        )

    def due_at(
        self, simulation_time: datetime, store_ids: Collection[str] | None = None
    ) -> tuple[PurchaseOrder, ...]:
        return tuple(
            sorted(
                (
                    order
                    for order in self._orders.values()
                    if order.expected_at <= simulation_time
                    and (store_ids is None or order.store_id in store_ids)
                ),
                key=lambda order: (order.expected_at, order.purchase_order_id),
            )
        )

    def remove(self, purchase_order_id: str) -> PurchaseOrder:
        try:
            return self._orders.pop(purchase_order_id)
        except KeyError as error:
            msg = f"pending purchase order does not exist: {purchase_order_id}"
            raise ValueError(msg) from error

    def orders(self) -> tuple[PurchaseOrder, ...]:
        """Return deterministic pending orders for an operational snapshot."""
        return tuple(
            sorted(
                self._orders.values(),
                key=lambda order: (order.expected_at, order.purchase_order_id),
            )
        )


def load_reorder_policies(
    path: Path = DEFAULT_REORDER_POLICY_PATH,
) -> tuple[ReorderPolicy, ...]:
    return tuple(
        ReorderPolicy(
            store_id=_required_string(record, "store_id"),
            ingredient_id=_required_string(record, "ingredient_id"),
            reorder_point=_decimal_value(record, "reorder_point"),
            target_quantity=_decimal_value(record, "target_quantity"),
        )
        for record in _load_records(path, "reorder_policies")
    )


def load_supplier_lead_time_policies(
    path: Path = DEFAULT_SUPPLIER_LEAD_TIME_PATH,
) -> tuple[SupplierLeadTimePolicy, ...]:
    return tuple(
        SupplierLeadTimePolicy(
            supplier_id=_required_string(record, "supplier_id"),
            lead_time_days=_non_negative_int(record, "lead_time_days"),
        )
        for record in _load_records(path, "supplier_lead_times")
    )


class ProcurementProcessor:
    """Creates POs from policy checks and receives only due pending POs."""

    def __init__(
        self,
        master_data: RestaurantMasterData,
        inventory: InventoryState,
        reorder_policies: Iterable[ReorderPolicy],
        lead_time_policies: Iterable[SupplierLeadTimePolicy],
        rng: random.Random,
        pending_orders: PendingPurchaseOrderState | None = None,
        lead_time_delay: SupplierLeadTimeDelay | None = None,
    ) -> None:
        self._inventory = inventory
        self._rng = rng
        self._pending_orders = (
            PendingPurchaseOrderState() if pending_orders is None else pending_orders
        )
        self._ingredients = {
            ingredient.ingredient_id: ingredient
            for ingredient in master_data.ingredients
        }
        self._store_ids = {store.store_id for store in master_data.stores}
        self._policies = _index_reorder_policies(reorder_policies)
        self._lead_times = _index_lead_time_policies(lead_time_policies)
        self._lead_time_delay = lead_time_delay
        self._validate_configuration(master_data)

    @property
    def pending_orders(self) -> PendingPurchaseOrderState:
        return self._pending_orders

    @property
    def reorder_policies(self) -> tuple[ReorderPolicy, ...]:
        """Return effective policies for an operational snapshot."""
        return tuple(
            sorted(
                self._policies.values(),
                key=lambda policy: (policy.store_id, policy.ingredient_id),
            )
        )

    def evaluate_reorders(
        self,
        simulation_time: datetime,
        run_id: str,
        store_ids: Collection[str] | None = None,
    ) -> tuple[EventEnvelope, ...]:
        """Evaluate policies once; this does not advance clocks or schedule work."""
        events = []
        for policy in sorted(
            self._policies.values(),
            key=lambda item: (item.store_id, item.ingredient_id),
        ):
            if store_ids is not None and policy.store_id not in store_ids:
                continue
            if self._pending_orders.has_pending(policy.store_id, policy.ingredient_id):
                continue
            balance = self._inventory.balance_for(policy.store_id, policy.ingredient_id)
            if balance.quantity > policy.reorder_point:
                continue
            ingredient = self._ingredients[policy.ingredient_id]
            lead_time = self._lead_times[ingredient.supplier_id]
            delay_days = (
                self._lead_time_delay.additional_days_at(
                    ingredient.supplier_id, simulation_time
                )
                if self._lead_time_delay is not None
                else 0
            )
            if delay_days < 0:
                msg = "SupplierLeadTimeDelay must return non-negative days"
                raise ValueError(msg)
            order = PurchaseOrder(
                purchase_order_id=self._new_id(),
                store_id=policy.store_id,
                supplier_id=ingredient.supplier_id,
                ingredient_id=ingredient.ingredient_id,
                ordered_quantity=policy.target_quantity - balance.quantity,
                unit=balance.unit,
                ordered_at=simulation_time,
                expected_at=simulation_time
                + timedelta(days=lead_time.lead_time_days + delay_days),
                run_id=run_id,
            )
            self._pending_orders.add(order)
            events.append(_purchase_order_event(order, simulation_time))
        return tuple(events)

    def receive_due(
        self, simulation_time: datetime, store_ids: Collection[str] | None = None
    ) -> tuple[EventEnvelope, ...]:
        """Receive full quantities only for pending orders due by simulation time."""
        events = []
        for order in self._pending_orders.due_at(simulation_time, store_ids):
            receipt = self._inventory.receive(
                order.store_id, order.ingredient_id, order.ordered_quantity
            )
            self._pending_orders.remove(order.purchase_order_id)
            event = _inventory_received_event(
                order, receipt, simulation_time, self._new_id()
            )
            events.append(event)
        return tuple(events)

    def _validate_configuration(self, master_data: RestaurantMasterData) -> None:
        supplier_ids = {supplier.supplier_id for supplier in master_data.suppliers}
        if set(self._lead_times) != supplier_ids:
            missing = sorted(supplier_ids - set(self._lead_times))
            extra = sorted(set(self._lead_times) - supplier_ids)
            msg = (
                "supplier lead time policies mismatch; "
                f"missing={missing}, extra={extra}"
            )
            raise ValueError(msg)
        for policy in self._policies.values():
            if policy.store_id not in self._store_ids:
                msg = f"reorder policy references unknown store: {policy.store_id}"
                raise ValueError(msg)
            if policy.ingredient_id not in self._ingredients:
                msg = (
                    "reorder policy references unknown ingredient: "
                    f"{policy.ingredient_id}"
                )
                raise ValueError(msg)

    def _new_id(self) -> str:
        return str(UUID(int=self._rng.getrandbits(128)))


def _index_reorder_policies(
    policies: Iterable[ReorderPolicy],
) -> dict[tuple[str, str], ReorderPolicy]:
    indexed = {}
    for policy in policies:
        key = (policy.store_id, policy.ingredient_id)
        if key in indexed:
            msg = f"duplicate reorder policy: {key}"
            raise ValueError(msg)
        indexed[key] = policy
    return indexed


def _index_lead_time_policies(
    policies: Iterable[SupplierLeadTimePolicy],
) -> dict[str, SupplierLeadTimePolicy]:
    indexed = {}
    for policy in policies:
        if policy.supplier_id in indexed:
            msg = f"duplicate supplier lead time policy: {policy.supplier_id}"
            raise ValueError(msg)
        indexed[policy.supplier_id] = policy
    return indexed


def _purchase_order_event(order: PurchaseOrder, occurred_at: datetime) -> EventEnvelope:
    return EventEnvelope(
        schema_version="1.0",
        event_id=order.purchase_order_id,
        event_type="purchase_order_created",
        domain="restaurant",
        occurred_at=occurred_at,
        run_id=order.run_id,
        data={
            "purchase_order_id": order.purchase_order_id,
            "store_id": order.store_id,
            "supplier_id": order.supplier_id,
            "ingredient_id": order.ingredient_id,
            "ordered_quantity": order.ordered_quantity,
            "unit": order.unit.value,
            "expected_at": order.expected_at,
        },
    )


def _inventory_received_event(
    order: PurchaseOrder,
    receipt: InventoryReceipt,
    occurred_at: datetime,
    event_id: str,
) -> EventEnvelope:
    return EventEnvelope(
        schema_version="1.0",
        event_id=event_id,
        event_type="inventory_received",
        domain="restaurant",
        occurred_at=occurred_at,
        run_id=order.run_id,
        data={
            "purchase_order_id": order.purchase_order_id,
            "store_id": receipt.store_id,
            "supplier_id": order.supplier_id,
            "ingredient_id": receipt.ingredient_id,
            "received_quantity": receipt.received_quantity,
            "unit": receipt.unit.value,
            "remaining_quantity": receipt.remaining_quantity,
        },
    )


def _load_records(path: Path, key: str) -> list[dict[str, Any]]:
    try:
        with path.open(encoding="utf-8") as seed_file:
            document = json.load(seed_file)
    except FileNotFoundError as error:
        msg = f"procurement policy seed file does not exist: {path}"
        raise ValueError(msg) from error
    except json.JSONDecodeError as error:
        msg = f"procurement policy seed file is not valid JSON: {path}"
        raise ValueError(msg) from error
    records = document.get(key)
    if not isinstance(records, list) or not all(
        isinstance(record, dict) for record in records
    ):
        msg = f"procurement policy seed must contain a '{key}' list: {path}"
        raise ValueError(msg)
    return records


def _required_string(record: dict[str, Any], field_name: str) -> str:
    value = record.get(field_name)
    if not isinstance(value, str) or not value:
        msg = f"'{field_name}' must be a non-empty string"
        raise ValueError(msg)
    return value


def _decimal_value(record: dict[str, Any], field_name: str) -> Decimal:
    try:
        return Decimal(str(record.get(field_name)))
    except (InvalidOperation, ValueError) as error:
        msg = f"'{field_name}' must be a decimal number"
        raise ValueError(msg) from error


def _non_negative_int(record: dict[str, Any], field_name: str) -> int:
    value = record.get(field_name)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        msg = f"'{field_name}' must be a non-negative integer"
        raise ValueError(msg)
    return value
