"""Streaming historical generation for the restaurant domain.

The traffic rate supplied to this module is the expected number of orders per
minute. Events are yielded immediately,
so callers can serialize and write a long period without retaining it in
memory.
"""

from __future__ import annotations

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
from app.traffic.arrivals import poisson_sample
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
        *,
        traffic_rng: random.Random | None = None,
        arrival_rng: random.Random | None = None,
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
        # Count sampling and arrival-time sampling must not consume the business
        # RNG used for IDs, basket choice, and procurement decisions.
        self._traffic_rng = traffic_rng or _clone_rng(rng, discard=1)
        self._arrival_rng = arrival_rng or _clone_rng(rng, discard=2)
        self._run_id = run_id
        self._interval = interval
        self._store_lifecycle = store_lifecycle
        self._completed = False
        self._completed_at: datetime | None = None

    def generate(self) -> Iterator[EventEnvelope]:
        """Yield scheduled and arrival-driven events in event-time order."""
        while True:
            bucket_start = self._clock.now()
            bucket_end = bucket_start + self._interval
            yield from self._events_in_bucket(bucket_start, bucket_end)
            if self._clock.is_finished:
                self._completed = True
                self._completed_at = bucket_end
                return
            self._clock.advance(self._interval)

    def final_snapshot(self) -> HistoricalOperationalSnapshot:
        """Export state only after the complete Historical stream was consumed."""
        if not self._completed:
            msg = "Historical stream must be consumed before exporting a snapshot"
            raise RuntimeError(msg)
        assert self._completed_at is not None
        return HistoricalOperationalSnapshot.from_runtime(
            self._completed_at,
            self._run_id,
            self._sales_processor.inventory,
            self._procurement_processor.pending_orders,
            self._procurement_processor,
        )

    def _events_in_bucket(
        self, bucket_start: datetime, bucket_end: datetime
    ) -> Iterator[EventEnvelope]:
        active_store_ids = (
            self._store_lifecycle.activate_and_select(
                bucket_start, self._sales_processor.inventory
            )
            if self._store_lifecycle is not None
            else None
        )
        yield from self._process_due_through(bucket_start, active_store_ids)
        yield from self._evaluate_reorders(bucket_start, active_store_ids)
        yield from self._process_due_through(bucket_start, active_store_ids)

        for occurred_at, _, store_id in self._arrival_schedule(
            bucket_start, bucket_end, active_store_ids
        ):
            yield from self._process_due_through(occurred_at, active_store_ids)
            order_event = self._order_generator.generate(store_id, occurred_at)
            try:
                consumption_events = self._sales_processor.process(order_event)
            except InsufficientInventoryError:
                # A stockout scenario will later model rejected orders explicitly.
                continue
            yield order_event
            yield from consumption_events
            yield from self._evaluate_reorders(occurred_at, active_store_ids)
            yield from self._process_due_through(occurred_at, active_store_ids)

        yield from self._process_due_through(bucket_end, active_store_ids)
        yield from self._evaluate_reorders(bucket_end, active_store_ids)

    def _arrival_schedule(
        self,
        bucket_start: datetime,
        bucket_end: datetime,
        active_store_ids: frozenset[str] | None,
    ) -> tuple[tuple[datetime, int, str], ...]:
        """Sample one Poisson count per store, then sort uniform arrivals."""
        duration_seconds = (bucket_end - bucket_start).total_seconds()
        arrivals: list[tuple[datetime, int, str]] = []
        sequence = 0
        for store_id in sorted(self._traffic_by_store):
            if active_store_ids is not None and store_id not in active_store_ids:
                continue
            expected_count = (
                self._traffic_by_store[store_id].rate_at(bucket_start)
                * duration_seconds
                / 60
            )
            order_count = poisson_sample(expected_count, self._traffic_rng)
            for _ in range(order_count):
                # random() is in [0.0, 1.0), preserving the half-open bucket.
                occurred_at = bucket_start + timedelta(
                    seconds=self._arrival_rng.random() * duration_seconds
                )
                arrivals.append((occurred_at, sequence, store_id))
                sequence += 1
        return tuple(sorted(arrivals))

    def _receive_due(
        self, when: datetime, active_store_ids: frozenset[str] | None
    ) -> tuple[EventEnvelope, ...]:
        if active_store_ids is None:
            return self._procurement_processor.receive_due(when)
        return self._procurement_processor.receive_due(when, active_store_ids)

    def _process_due_through(
        self, until: datetime, active_store_ids: frozenset[str] | None
    ) -> Iterator[EventEnvelope]:
        """Apply each receipt at its own scheduled business time.

        A later order arrival must not make an already-due receipt appear to
        mutate inventory at that later arrival time.  The pending queue gives
        us the next due timestamp, so receipts can be interleaved with arrival
        processing in true event-time order.
        """
        pending_orders = getattr(self._procurement_processor, "pending_orders", None)
        if pending_orders is None:
            # Lightweight test doubles may intentionally expose only the
            # processor protocol used before scheduled receipt support.
            yield from self._receive_due(until, active_store_ids)
            return
        while True:
            due_orders = pending_orders.due_at(until, active_store_ids)
            if not due_orders:
                return
            due_at = due_orders[0].expected_at
            yield from self._receive_due(due_at, active_store_ids)
            yield from self._evaluate_reorders(due_at, active_store_ids)

    def _evaluate_reorders(
        self, when: datetime, active_store_ids: frozenset[str] | None
    ) -> tuple[EventEnvelope, ...]:
        if active_store_ids is None:
            return self._procurement_processor.evaluate_reorders(when, self._run_id)
        return self._procurement_processor.evaluate_reorders(
            when, self._run_id, active_store_ids
        )


def _clone_rng(rng: random.Random, *, discard: int) -> random.Random:
    clone = random.Random()
    clone.setstate(rng.getstate())
    for _ in range(discard):
        clone.random()
    return clone


def create_historical_rngs(
    seed: int,
) -> tuple[random.Random, random.Random, random.Random]:
    """Create stable, independent business, traffic-count, and arrival streams."""
    return (
        random.Random(f"{seed}:business"),
        random.Random(f"{seed}:traffic"),
        random.Random(f"{seed}:arrival"),
    )
