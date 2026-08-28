"""Generation of one valid restaurant order event."""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from restaurant_contract.event import EventEnvelope

from app.domains.restaurant.models import RestaurantMasterData, StoreMenu
from app.domains.restaurant.profile import MenuDemandProfile


@dataclass(frozen=True, slots=True)
class OrderCreated:
    """Business payload for one customer order."""

    order_id: str
    store_id: str
    menu_id: str
    quantity: int
    unit_price: int
    total_price: int

    def as_data(self) -> dict[str, object]:
        return {
            "order_id": self.order_id,
            "store_id": self.store_id,
            "menu_id": self.menu_id,
            "quantity": self.quantity,
            "unit_price": self.unit_price,
            "total_price": self.total_price,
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
        selected = self._select_menu(store_id, candidates, occurred_at)
        quantity = self._select_quantity()
        payload = OrderCreated(
            order_id=self._new_id(),
            store_id=store_id,
            menu_id=selected.menu_id,
            quantity=quantity,
            unit_price=selected.unit_price,
            total_price=selected.unit_price * quantity,
        )
        return EventEnvelope(
            schema_version="1.0",
            event_id=self._new_id(),
            event_type="order_created",
            domain="restaurant",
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

    def _select_menu(
        self,
        store_id: str,
        candidates: tuple[StoreMenu, ...],
        occurred_at: datetime,
    ) -> StoreMenu:
        weights = [
            self._menu_demand.weight_for(store_id, candidate.menu_id, occurred_at)
            for candidate in candidates
        ]
        if not any(weights):
            msg = f"active menus have no positive demand weight: {store_id}"
            raise ValueError(msg)
        return self._rng.choices(candidates, weights=weights, k=1)[0]

    def _select_quantity(self) -> int:
        return self._rng.choices((1, 2, 3), weights=(0.72, 0.22, 0.06), k=1)[0]

    def _new_id(self) -> str:
        return str(UUID(int=self._rng.getrandbits(128)))
