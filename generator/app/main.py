"""Command-line entry point for the realtime customer traffic producer."""

from __future__ import annotations

import random
import signal
from threading import Event
from types import FrameType
from uuid import uuid4

from app.config import Settings, SimulationMode
from app.core.clock import RealtimeClock, ScaledRealtimeClock, SimulationClock
from app.domains.restaurant.profile import (
    create_menu_demand_profile,
    create_store_traffic_profile,
)
from app.domains.restaurant.scenarios import (
    ScenarioSchedule,
    ScenarioTrafficProfile,
    create_restaurant_scenario,
    customer_demand_scenario,
)
from app.domains.restaurant.schedule import create_restaurant_schedule
from app.realtime.backend_client import HttpBackendClient
from app.realtime.producer import RestaurantRealtimeProducer
from app.traffic.controller import TrafficController


def main() -> None:
    """Run a virtual customer that submits realtime orders to Backend."""
    settings = Settings.from_env()
    if settings.mode is not SimulationMode.REALTIME:
        msg = (
            "MODE=historical is not available through app.main. "
            "Use the dedicated Historical runner: "
            "uv run python -m scripts.run_historical. "
            "app.main supports MODE=realtime only."
        )
        raise ValueError(msg)

    stop_requested = Event()
    _install_signal_handlers(stop_requested)
    _create_realtime_producer(settings, _create_run_id(settings)).run(stop_requested)


def _create_realtime_producer(
    settings: Settings, run_id: str
) -> RestaurantRealtimeProducer:
    backend = HttpBackendClient(settings.backend_url, settings.request_timeout)
    master_data = backend.restaurant_master_data()
    scenario = create_restaurant_scenario(settings.scenario)
    demand_scenario = customer_demand_scenario(scenario)
    area_by_id = {area.area_id: area for area in master_data.areas}
    traffic_by_store = {
        store.store_id: TrafficController(
            ScenarioSchedule(
                store.store_id, create_restaurant_schedule(), demand_scenario
            ),
            ScenarioTrafficProfile(
                store.store_id,
                create_store_traffic_profile(store, area_by_id[store.area_id]),
                demand_scenario,
            ),
        )
        for store in master_data.stores
        if store.is_active
    }
    return RestaurantRealtimeProducer(
        clock=_create_clock(settings),
        traffic_by_store=traffic_by_store,
        menu_demand=create_menu_demand_profile(master_data, demand_scenario),
        backend=backend,
        rng=random.Random(settings.seed),
        run_id=run_id,
        time_scale=settings.time_scale,
    )


def _create_run_id(settings: Settings) -> str:
    if settings.run_id is not None:
        return settings.run_id
    return f"{settings.mode.value}-{uuid4()}"


def _create_clock(settings: Settings) -> SimulationClock:
    # A bounded dev/demo run may provide an explicit simulation start while
    # keeping the production realtime mode backed by wall-clock time.
    if settings.start_at is not None:
        return ScaledRealtimeClock(settings.start_at, settings.time_scale)
    realtime_clock = RealtimeClock(settings.timezone)
    if settings.time_scale == 1:
        return realtime_clock
    return ScaledRealtimeClock(realtime_clock.now(), settings.time_scale)


def _install_signal_handlers(stop_requested: Event) -> None:
    def request_stop(signum: int, frame: FrameType | None) -> None:
        del signum, frame
        stop_requested.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)


if __name__ == "__main__":
    main()
