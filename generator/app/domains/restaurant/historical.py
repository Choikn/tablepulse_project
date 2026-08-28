"""Streaming historical generation for the restaurant domain.

The traffic rate supplied to this module is the expected number of orders per
simulation interval (one minute by default).  Events are yielded immediately,
so callers can serialize and write a long period without retaining it in
memory.
"""

from __future__ import annotations

import math
import random
from collections.abc import Iterable, Iterator, Mapping
from datetime import datetime, timedelta

from restaurant_contract.event import EventEnvelope

from app.core.clock import HistoricalClock
from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.inventory import (
    InitialInventoryItem,
    InsufficientInventoryError,
    InventoryBalance,
    InventoryState,
)
from app.domains.restaurant.models import RestaurantMasterData, Store
from app.domains.restaurant.procurement import ProcurementProcessor
from app.domains.restaurant.sales import SalesInventoryProcessor
from app.domains.restaurant.snapshot import HistoricalOperationalSnapshot
from app.traffic.controller import TrafficController


class HistoricalStoreLifecycle:
    """Activates a Store's initial runtime inventory on its opening date only."""

    def __init__(
        self, stores: Iterable[Store], initial_balances: Iterable[InventoryBalance]
    ) -> None:
        self._stores = tuple(sorted(stores, key=lambda store: store.store_id))
        self._balances_by_store: dict[str, tuple[InventoryBalance, ...]] = {}
        for balance in initial_balances:
            self._balances_by_store.setdefault(balance.store_id, ())
            self._balances_by_store[balance.store_id] += (balance,)
        self._activated_store_ids: set[str] = set()

    def activate_and_select(
        self, simulation_time: datetime, inventory: InventoryState
    ) -> frozenset[str]:
        """Activate newly opened Stores and return all lifecycle-active Store IDs."""
        active_store_ids = frozenset(
            store.store_id
            for store in self._stores
            if store.is_active and simulation_time.date() >= store.opened_at
        )
        for store_id in sorted(active_store_ids - self._activated_store_ids):
            inventory.activate(self._balances_by_store.get(store_id, ()))
            self._activated_store_ids.add(store_id)
        return active_store_ids


def create_historical_inventory_state(
    master_data: RestaurantMasterData,
    initial_items: Iterable[InitialInventoryItem],
) -> tuple[InventoryState, HistoricalStoreLifecycle]:
    """Keep all initial inventory as templates until each Store opens."""
    initial_balances = InventoryState.initial_balances(master_data, initial_items)
    return InventoryState(()), HistoricalStoreLifecycle(
        master_data.stores, initial_balances
    )


class RestaurantHistoricalGenerator:
    """Generate restaurant events over a virtual clock, one interval at a time.

    Receipt and procurement work are evaluated independently of sales.  Their
    shared dependency is only the mutable inventory state owned by the
    processors passed into this orchestrator.
    """

    def __init__(
        self,
        clock: HistoricalClock,
        traffic_by_store: Mapping[str, TrafficController],
        order_generator: RestaurantOrderGenerator,
        sales_processor: SalesInventoryProcessor,
        procurement_processor: ProcurementProcessor,
        rng: random.Random,
        run_id: str,
        interval: timedelta = timedelta(minutes=1),
        store_lifecycle: HistoricalStoreLifecycle | None = None,
    ) -> None:
        if not traffic_by_store:
            msg = "traffic_by_store must not be empty"
            raise ValueError(msg)
        if interval <= timedelta():
            msg = "interval must be positive"
            raise ValueError(msg)
        if (clock.end_at - clock.now()) % interval != timedelta():
            msg = "historical clock range must align with interval"
            raise ValueError(msg)

        self._clock = clock
        self._traffic_by_store = dict(traffic_by_store)
        self._order_generator = order_generator
        self._sales_processor = sales_processor
        self._procurement_processor = procurement_processor
        self._rng = rng
        self._run_id = run_id
        self._interval = interval
        self._store_lifecycle = store_lifecycle
        self._completed = False

    def generate(self) -> Iterator[EventEnvelope]:
        """Yield receipts, sales events, and purchase orders in time order."""
        while True:
            now = self._clock.now()
            yield from self._events_at(now)
            if self._clock.is_finished:
                self._completed = True
                return
            self._clock.advance(self._interval)

    def final_snapshot(self) -> HistoricalOperationalSnapshot:
        """Export state only after the complete Historical stream was consumed."""
        if not self._completed:
            msg = "Historical stream must be consumed before exporting a snapshot"
            raise RuntimeError(msg)
        return HistoricalOperationalSnapshot.from_runtime(
            self._clock.now(),
            self._run_id,
            self._sales_processor.inventory,
            self._procurement_processor.pending_orders,
            self._procurement_processor,
        )

    def _events_at(self, now: datetime) -> Iterator[EventEnvelope]:
        active_store_ids = (
            self._store_lifecycle.activate_and_select(
                now, self._sales_processor.inventory
            )
            if self._store_lifecycle is not None
            else None
        )
        if active_store_ids is None:
            yield from self._procurement_processor.receive_due(now)
        else:
            yield from self._procurement_processor.receive_due(now, active_store_ids)

        for store_id in sorted(self._traffic_by_store):
            if active_store_ids is not None and store_id not in active_store_ids:
                continue
            order_count = _poisson_sample(
                self._traffic_by_store[store_id].rate_at(now), self._rng
            )
            for _ in range(order_count):
                order_event = self._order_generator.generate(store_id, now)
                try:
                    consumption_events = self._sales_processor.process(order_event)
                except InsufficientInventoryError:
                    # A stockout scenario will later model rejected orders
                    # explicitly.  Until then, preserve inventory consistency
                    # and omit a sale that cannot be fulfilled.
                    continue
                yield order_event
                yield from consumption_events

        if active_store_ids is None:
            yield from self._procurement_processor.evaluate_reorders(now, self._run_id)
        else:
            yield from self._procurement_processor.evaluate_reorders(
                now, self._run_id, active_store_ids
            )


def _poisson_sample(expected_count: float, rng: random.Random) -> int:
    """Sample a Poisson arrival count without adding a numerical dependency."""
    if expected_count < 0:
        msg = "expected_count must be non-negative"
        raise ValueError(msg)
    if expected_count == 0:
        return 0

    # Knuth's algorithm is clear and appropriate for the modest per-minute
    # restaurant rates used by this initial historical implementation.
    threshold = math.exp(-expected_count)
    product = 1.0
    count = 0
    while product > threshold:
        count += 1
        product *= rng.random()
    return count - 1
