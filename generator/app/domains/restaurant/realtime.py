"""Realtime orchestration that reuses existing restaurant domain processors."""

from __future__ import annotations

import math
import random
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from threading import Event

from restaurant_contract.event import EventEnvelope

from app.core.clock import SimulationClock
from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.inventory import InsufficientInventoryError
from app.domains.restaurant.procurement import ProcurementProcessor
from app.domains.restaurant.sales import SalesInventoryProcessor
from app.traffic.controller import TrafficController


class RestaurantRealtimeLoop:
    """Run fixed simulation-time buckets and emit events without buffering."""

    def __init__(
        self,
        clock: SimulationClock,
        traffic_by_store: Mapping[str, TrafficController],
        order_generator: RestaurantOrderGenerator,
        sales_processor: SalesInventoryProcessor,
        procurement_processor: ProcurementProcessor,
        rng: random.Random,
        run_id: str,
        emit: Callable[[EventEnvelope], None],
        time_scale: float,
        bucket: timedelta = timedelta(seconds=1),
    ) -> None:
        if not traffic_by_store:
            msg = "traffic_by_store must not be empty"
            raise ValueError(msg)
        if time_scale <= 0:
            msg = "time_scale must be positive"
            raise ValueError(msg)
        if bucket <= timedelta():
            msg = "bucket must be positive"
            raise ValueError(msg)
        self._clock = clock
        self._traffic_by_store = dict(traffic_by_store)
        self._order_generator = order_generator
        self._sales_processor = sales_processor
        self._procurement_processor = procurement_processor
        self._rng = rng
        self._run_id = run_id
        self._emit = emit
        self._time_scale = time_scale
        self._bucket = bucket

    def run(self, stop_requested: Event) -> None:
        """Process one-second buckets until a signal requests shutdown."""
        while not stop_requested.is_set():
            self.run_once(self._clock.now())
            stop_requested.wait(self._bucket.total_seconds() / self._time_scale)

    def run_once(self, simulation_time: datetime) -> None:
        """Process exactly one bucket; exposed to keep tests wall-clock free."""
        self._emit_all(self._procurement_processor.receive_due(simulation_time))
        expected_multiplier = self._bucket.total_seconds() / 60
        for store_id in sorted(self._traffic_by_store):
            expected_count = (
                self._traffic_by_store[store_id].rate_at(simulation_time)
                * expected_multiplier
            )
            for _ in range(_poisson_sample(expected_count, self._rng)):
                order_event = self._order_generator.generate(store_id, simulation_time)
                try:
                    consumption_events = self._sales_processor.process(order_event)
                except InsufficientInventoryError:
                    continue
                self._emit(order_event)
                self._emit_all(consumption_events)
        self._emit_all(
            self._procurement_processor.evaluate_reorders(simulation_time, self._run_id)
        )

    def _emit_all(self, events: tuple[EventEnvelope, ...]) -> None:
        for event in events:
            self._emit(event)


def _poisson_sample(expected_count: float, rng: random.Random) -> int:
    if expected_count < 0:
        msg = "expected_count must be non-negative"
        raise ValueError(msg)
    if expected_count == 0:
        return 0
    threshold = math.exp(-expected_count)
    product = 1.0
    count = 0
    while product > threshold:
        count += 1
        product *= rng.random()
    return count - 1
