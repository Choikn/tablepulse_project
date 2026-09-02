"""Generation of one valid restaurant order event."""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from restaurant_contract.event import HISTORICAL_GENERATOR_SOURCE, EventEnvelope

from app.domains.restaurant.basket import choose_order_items
from app.domains.restaurant.models import RestaurantMasterData, StoreMenu
from app.domains.restaurant.profile import MenuDemandProfile


@dataclass(frozen=True, slots=True)
class OrderCreated:
    """Business payload for one customer order."""

    order_id: str
    store_id: str
    items: tuple[dict[str, object], ...]
    total_amount: int

    def as_data(self) -> dict[str, object]:
        return {
            "order_id": self.order_id,
            "store_id": self.store_id,
            "items": list(self.items),
            "total_amount": self.total_amount,
        }


class RestaurantOrderGenerator:
    """Creates one order after an upstream component decides it should occur."""

    def __init__(
        self,
        master_data: RestaurantMasterData,
        menu_demand: MenuDemandProfile,
        rng: random.Random,
        run_id: str,
    ) -> None:
        self._master_data = master_data
        self._menu_demand = menu_demand
        self._rng = rng
        self._run_id = run_id

    def generate(self, store_id: str, occurred_at: datetime) -> EventEnvelope:
        """Generate one valid order event for an already-approved occurrence."""
        candidates = self._active_store_menus(store_id)
        candidates_by_id = {candidate.menu_id: candidate for candidate in candidates}
        requested_items = choose_order_items(
            tuple(candidates_by_id),
            lambda menu_id: self._menu_demand.weight_for(
                store_id, menu_id, occurred_at
            ),
            self._rng,
        )
        if not requested_items:
            msg = f"active menus have no positive demand weight: {store_id}"
            raise ValueError(msg)
        items = tuple(
            {
                "menu_id": item.menu_id,
                "quantity": item.quantity,
                "unit_price": candidates_by_id[item.menu_id].unit_price,
            }
            for item in requested_items
        )
        payload = OrderCreated(
            order_id=self._new_id(),
            store_id=store_id,
            items=items,
            total_amount=sum(
                candidates_by_id[item.menu_id].unit_price * item.quantity
                for item in requested_items
            ),
        )
        return EventEnvelope(
            schema_version="1.0",
            event_id=self._new_id(),
            event_type="order_created",
            domain="restaurant",
            source=HISTORICAL_GENERATOR_SOURCE,
            occurred_at=occurred_at,
            run_id=self._run_id,
            data=payload.as_data(),
        )

    def _active_store_menus(self, store_id: str) -> tuple[StoreMenu, ...]:
        candidates = tuple(
            store_menu
            for store_menu in self._master_data.store_menus
            if store_menu.store_id == store_id and store_menu.is_active
        )
        if not candidates:
            msg = f"store has no active menus: {store_id}"
            raise ValueError(msg)
        return candidates

    def _new_id(self) -> str:
        return str(UUID(int=self._rng.getrandbits(128)))
