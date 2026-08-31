"""Realtime customer traffic generation against the operational Backend."""

from __future__ import annotations

import random
from collections.abc import Mapping
from datetime import datetime, timedelta
from threading import Event
from uuid import UUID

from app.core.clock import SimulationClock
from app.domains.restaurant.basket import choose_order_items
from app.domains.restaurant.profile import MenuDemandProfile
from app.realtime.backend_client import BackendClient, BackendRequestError
from app.traffic.arrivals import poisson_sample
from app.traffic.controller import TrafficController


class RestaurantRealtimeProducer:
    """Generate customer order intentions and submit them to Backend APIs."""

    def __init__(
        self,
        clock: SimulationClock,
        traffic_by_store: Mapping[str, TrafficController],
        menu_demand: MenuDemandProfile,
        backend: BackendClient,
        rng: random.Random,
        run_id: str,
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
        self._menu_demand = menu_demand
        self._backend = backend
        self._rng = rng
        self._run_id = run_id
        self._time_scale = time_scale
        self._bucket = bucket

    def run(self, stop_requested: Event) -> None:
        while not stop_requested.is_set():
            self.run_once(self._clock.now())
            stop_requested.wait(self._bucket.total_seconds() / self._time_scale)

    def run_once(self, simulation_time: datetime) -> None:
        expected_multiplier = self._bucket.total_seconds() / 60
        for store_id in sorted(self._traffic_by_store):
            expected_count = (
                self._traffic_by_store[store_id].rate_at(simulation_time)
                * expected_multiplier
            )
            for _ in range(poisson_sample(expected_count, self._rng)):
                menus = self._backend.available_menus(store_id)
                if not menus:
                    continue
                requested_items = choose_order_items(
                    tuple(menu.menu_id for menu in menus),
                    lambda menu_id, current_store_id=store_id: (
                        self._menu_demand.weight_for(
                            current_store_id, menu_id, simulation_time
                        )
                    ),
                    self._rng,
                )
                if not requested_items:
                    continue
                try:
                    self._backend.create_order(
                        store_id,
                        tuple(
                            (item.menu_id, item.quantity) for item in requested_items
                        ),
                        self._idempotency_key(),
                    )
                except BackendRequestError:
                    # Availability can change between the read and transaction.
                    continue

    def _idempotency_key(self) -> str:
        request_id = UUID(int=self._rng.getrandbits(128))
        return f"{self._run_id}:{request_id}"
