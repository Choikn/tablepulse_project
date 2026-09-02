"""Sales flow from an order event to ingredient-consumption events."""

from __future__ import annotations

import random
from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

from restaurant_contract.event import EventEnvelope

from app.domains.restaurant.inventory import (
    InventoryConsumption,
    InventoryRequirement,
    InventoryState,
)
from app.domains.restaurant.models import RestaurantMasterData


@dataclass(frozen=True, slots=True)
class OrderReference:
    order_id: str
    store_id: str
    items: tuple[tuple[str, int], ...]


class RecipeConsumptionCalculator:
    """Calculates ingredient requirements from an order and Recipe/BOM."""

    def __init__(self, master_data: RestaurantMasterData) -> None:
        self._recipes_by_menu: dict[str, tuple[tuple[str, Decimal], ...]] = {}
        for line in master_data.recipe_lines:
            self._recipes_by_menu.setdefault(line.menu_id, ())
            recipe_line = (line.ingredient_id, line.quantity)
            self._recipes_by_menu[line.menu_id] += (recipe_line,)

    def requirements_for(
        self, order: OrderReference
    ) -> tuple[InventoryRequirement, ...]:
        quantities: dict[str, Decimal] = {}
        for menu_id, item_quantity in order.items:
            try:
                recipe_lines = self._recipes_by_menu[menu_id]
            except KeyError as error:
                raise ValueError(
                    f"recipe does not exist for menu: {menu_id}"
                ) from error
            for ingredient_id, quantity in recipe_lines:
                quantities[ingredient_id] = (
                    quantities.get(ingredient_id, Decimal("0"))
                    + quantity * item_quantity
                )
        return tuple(
            InventoryRequirement(order.store_id, ingredient_id, quantity)
            for ingredient_id, quantity in sorted(quantities.items())
        )


class SalesInventoryProcessor:
    """Applies one existing order to runtime inventory and emits consumption events."""

    def __init__(
        self,
        master_data: RestaurantMasterData,
        inventory: InventoryState,
        rng: random.Random,
    ) -> None:
        self._calculator = RecipeConsumptionCalculator(master_data)
        self._inventory = inventory
        self._rng = rng

    @property
    def inventory(self) -> InventoryState:
        """Expose the shared runtime state for a Historical snapshot export."""
        return self._inventory

    def process(self, order_event: EventEnvelope) -> tuple[EventEnvelope, ...]:
        """Derive ingredient consumption only from one order_created event."""
        order = _order_reference(order_event)
        requirements = self._calculator.requirements_for(order)
        consumptions = self._inventory.consume(requirements)
        return tuple(
            _inventory_consumed_event(order_event, order, consumption, self._new_id())
            for consumption in consumptions
        )

    def _new_id(self) -> str:
        return str(UUID(int=self._rng.getrandbits(128)))


def _order_reference(order_event: EventEnvelope) -> OrderReference:
    if order_event.event_type != "order_created" or order_event.domain != "restaurant":
        msg = "SalesInventoryProcessor requires a restaurant order_created event"
        raise ValueError(msg)
    return OrderReference(
        order_id=_data_string(order_event, "order_id"),
        store_id=_data_string(order_event, "store_id"),
        items=_data_items(order_event),
    )


def _data_string(event: EventEnvelope, field_name: str) -> str:
    value = event.data.get(field_name)
    if not isinstance(value, str) or not value:
        msg = f"order_created data field '{field_name}' must be a non-empty string"
        raise ValueError(msg)
    return value


def _data_items(event: EventEnvelope) -> tuple[tuple[str, int], ...]:
    value = event.data.get("items")
    if not isinstance(value, (list, tuple)) or not value:
        raise ValueError("order_created data field 'items' must be a non-empty list")
    items: list[tuple[str, int]] = []
    for item in value:
        if not isinstance(item, dict):
            raise ValueError("order_created items must be objects")
        menu_id = item.get("menu_id")
        quantity = item.get("quantity")
        if (
            not isinstance(menu_id, str)
            or not menu_id
            or not isinstance(quantity, int)
            or quantity <= 0
        ):
            raise ValueError("order_created items must have valid menu_id and quantity")
        items.append((menu_id, quantity))
    return tuple(items)


def _inventory_consumed_event(
    order_event: EventEnvelope,
    order: OrderReference,
    consumption: InventoryConsumption,
    event_id: str,
) -> EventEnvelope:
    return EventEnvelope(
        schema_version="1.0",
        event_id=event_id,
        event_type="inventory_consumed",
        domain="restaurant",
        source=order_event.source,
        occurred_at=order_event.occurred_at,
        run_id=order_event.run_id,
        data={
            "store_id": consumption.store_id,
            "order_id": order.order_id,
            "ingredient_id": consumption.ingredient_id,
            "consumed_quantity": consumption.consumed_quantity,
            "unit": consumption.unit.value,
            "remaining_quantity": consumption.remaining_quantity,
            "inventory_sequence": consumption.inventory_sequence,
        },
    )
