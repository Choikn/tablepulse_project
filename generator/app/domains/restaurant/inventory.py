"""Store-specific runtime inventory state."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from app.domains.restaurant.models import IngredientUnit, RestaurantMasterData

DEFAULT_INITIAL_INVENTORY_PATH = (
    Path(__file__).resolve().parents[3]
    / "seeds"
    / "restaurant"
    / "initial_inventory.json"
)


class InsufficientInventoryError(ValueError):
    """Raised before any mutation when an order cannot be fully consumed.

    A future stockout/order-lifecycle phase may introduce an explicit rejected
    or cancelled order event. Phase 2C only protects inventory consistency.
    """


@dataclass(frozen=True, slots=True)
class InventoryKey:
    store_id: str
    ingredient_id: str


@dataclass(frozen=True, slots=True)
class InitialInventoryItem:
    store_id: str
    ingredient_id: str
    quantity: Decimal

    def __post_init__(self) -> None:
        if self.quantity < Decimal("0"):
            msg = "initial inventory quantity must be non-negative"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class InventoryBalance:
    store_id: str
    ingredient_id: str
    quantity: Decimal
    unit: IngredientUnit


@dataclass(frozen=True, slots=True)
class InventoryRequirement:
    store_id: str
    ingredient_id: str
    quantity: Decimal

    def __post_init__(self) -> None:
        if self.quantity <= Decimal("0"):
            msg = "inventory requirement quantity must be positive"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class InventoryConsumption:
    store_id: str
    ingredient_id: str
    consumed_quantity: Decimal
    unit: IngredientUnit
    remaining_quantity: Decimal


@dataclass(frozen=True, slots=True)
class InventoryReceipt:
    store_id: str
    ingredient_id: str
    received_quantity: Decimal
    unit: IngredientUnit
    remaining_quantity: Decimal


def load_initial_inventory(
    path: Path = DEFAULT_INITIAL_INVENTORY_PATH,
) -> tuple[InitialInventoryItem, ...]:
    """Load deterministic initial inventory without treating it as master data."""
    try:
        with path.open(encoding="utf-8") as seed_file:
            document = json.load(seed_file)
    except FileNotFoundError as error:
        msg = f"initial inventory seed file does not exist: {path}"
        raise ValueError(msg) from error
    except json.JSONDecodeError as error:
        msg = f"initial inventory seed file is not valid JSON: {path}"
        raise ValueError(msg) from error

    records = document.get("initial_inventory")
    if not isinstance(records, list) or not all(
        isinstance(record, dict) for record in records
    ):
        msg = f"initial inventory seed must contain an 'initial_inventory' list: {path}"
        raise ValueError(msg)
    return tuple(_initial_item_from_record(record) for record in records)


class InventoryState:
    """Mutable current inventory, isolated from immutable master data."""

    def __init__(self, balances: Iterable[InventoryBalance]) -> None:
        self._balances: dict[InventoryKey, InventoryBalance] = {}
        for balance in balances:
            if balance.quantity < Decimal("0"):
                msg = "inventory balance quantity must be non-negative"
                raise ValueError(msg)
            key = InventoryKey(balance.store_id, balance.ingredient_id)
            if key in self._balances:
                msg = f"duplicate inventory balance: {key}"
                raise ValueError(msg)
            self._balances[key] = balance

    @classmethod
    def from_initial_inventory(
        cls,
        master_data: RestaurantMasterData,
        initial_items: Iterable[InitialInventoryItem],
        active_store_ids: set[str] | None = None,
    ) -> InventoryState:
        """Build state from validated initial inventory, optionally by Store scope."""
        balances = cls.initial_balances(master_data, initial_items)
        if active_store_ids is not None:
            balances = tuple(
                balance for balance in balances if balance.store_id in active_store_ids
            )
        return cls(balances)

    @staticmethod
    def initial_balances(
        master_data: RestaurantMasterData,
        initial_items: Iterable[InitialInventoryItem],
    ) -> tuple[InventoryBalance, ...]:
        """Validate all templates before a Historical lifecycle activates them."""
        store_ids = {store.store_id for store in master_data.stores}
        ingredients = {
            ingredient.ingredient_id: ingredient
            for ingredient in master_data.ingredients
        }
        balances: list[InventoryBalance] = []
        for item in initial_items:
            if item.store_id not in store_ids:
                msg = f"initial inventory references unknown store: {item.store_id}"
                raise ValueError(msg)
            ingredient = ingredients.get(item.ingredient_id)
            if ingredient is None:
                msg = (
                    "initial inventory references unknown ingredient: "
                    f"{item.ingredient_id}"
                )
                raise ValueError(msg)
            balances.append(
                InventoryBalance(
                    store_id=item.store_id,
                    ingredient_id=item.ingredient_id,
                    quantity=item.quantity,
                    unit=ingredient.unit,
                )
            )

        keys = {
            InventoryKey(balance.store_id, balance.ingredient_id)
            for balance in balances
        }
        missing_keys = _required_inventory_keys(master_data) - keys
        if missing_keys:
            missing = sorted(missing_keys, key=str)
            msg = f"initial inventory is missing recipe ingredients: {missing}"
            raise ValueError(msg)
        return tuple(balances)

    def activate(self, balances: Iterable[InventoryBalance]) -> None:
        """Add bootstrap balances once without emitting a business event."""
        for balance in balances:
            key = InventoryKey(balance.store_id, balance.ingredient_id)
            if key in self._balances:
                msg = f"inventory balance already exists: {key}"
                raise ValueError(msg)
            if balance.quantity < Decimal("0"):
                msg = "inventory balance quantity must be non-negative"
                raise ValueError(msg)
            self._balances[key] = balance

    def balances(self) -> tuple[InventoryBalance, ...]:
        """Return deterministic current balances for an operational snapshot."""
        return tuple(
            self._balances[key]
            for key in sorted(
                self._balances,
                key=lambda item: (item.store_id, item.ingredient_id),
            )
        )

    def balance_for(self, store_id: str, ingredient_id: str) -> InventoryBalance:
        key = InventoryKey(store_id, ingredient_id)
        try:
            return self._balances[key]
        except KeyError as error:
            msg = f"inventory balance does not exist: {key}"
            raise ValueError(msg) from error

    def consume(
        self, requirements: tuple[InventoryRequirement, ...]
    ) -> tuple[InventoryConsumption, ...]:
        """Atomically subtract a fully validated set of ingredient requirements."""
        balances = []
        seen_keys: set[InventoryKey] = set()
        for requirement in requirements:
            key = InventoryKey(requirement.store_id, requirement.ingredient_id)
            if key in seen_keys:
                msg = f"duplicate inventory requirement: {key}"
                raise ValueError(msg)
            seen_keys.add(key)
            balance = self.balance_for(requirement.store_id, requirement.ingredient_id)
            if balance.quantity < requirement.quantity:
                msg = f"insufficient inventory for {key}"
                raise InsufficientInventoryError(msg)
            balances.append((requirement, balance))

        consumptions = []
        for requirement, balance in balances:
            remaining = balance.quantity - requirement.quantity
            updated = InventoryBalance(
                store_id=balance.store_id,
                ingredient_id=balance.ingredient_id,
                quantity=remaining,
                unit=balance.unit,
            )
            key = InventoryKey(balance.store_id, balance.ingredient_id)
            self._balances[key] = updated
            consumptions.append(
                InventoryConsumption(
                    store_id=balance.store_id,
                    ingredient_id=balance.ingredient_id,
                    consumed_quantity=requirement.quantity,
                    unit=balance.unit,
                    remaining_quantity=remaining,
                )
            )
        return tuple(consumptions)

    def receive(
        self, store_id: str, ingredient_id: str, quantity: Decimal
    ) -> InventoryReceipt:
        """Increase one existing balance without interpreting procurement state."""
        if quantity <= Decimal("0"):
            msg = "received quantity must be positive"
            raise ValueError(msg)
        balance = self.balance_for(store_id, ingredient_id)
        remaining = balance.quantity + quantity
        updated = InventoryBalance(
            store_id=balance.store_id,
            ingredient_id=balance.ingredient_id,
            quantity=remaining,
            unit=balance.unit,
        )
        self._balances[InventoryKey(store_id, ingredient_id)] = updated
        return InventoryReceipt(
            store_id=store_id,
            ingredient_id=ingredient_id,
            received_quantity=quantity,
            unit=balance.unit,
            remaining_quantity=remaining,
        )


def _required_inventory_keys(master_data: RestaurantMasterData) -> set[InventoryKey]:
    recipes_by_menu: dict[str, tuple[str, ...]] = {}
    for line in master_data.recipe_lines:
        recipes_by_menu.setdefault(line.menu_id, ())
        recipes_by_menu[line.menu_id] += (line.ingredient_id,)

    return {
        InventoryKey(store_menu.store_id, ingredient_id)
        for store_menu in master_data.store_menus
        if store_menu.is_active
        for ingredient_id in recipes_by_menu[store_menu.menu_id]
    }


def _initial_item_from_record(record: dict[str, Any]) -> InitialInventoryItem:
    return InitialInventoryItem(
        store_id=_required_string(record, "store_id"),
        ingredient_id=_required_string(record, "ingredient_id"),
        quantity=_decimal_quantity(record, "quantity"),
    )


def _required_string(record: dict[str, Any], field_name: str) -> str:
    value = record.get(field_name)
    if not isinstance(value, str) or not value:
        msg = f"'{field_name}' must be a non-empty string"
        raise ValueError(msg)
    return value


def _decimal_quantity(record: dict[str, Any], field_name: str) -> Decimal:
    try:
        return Decimal(str(record.get(field_name)))
    except (InvalidOperation, ValueError) as error:
        msg = f"'{field_name}' must be a decimal number"
        raise ValueError(msg) from error
