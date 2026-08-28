"""Command-line entry point for realtime restaurant simulation."""

from __future__ import annotations

import random
import signal
from collections.abc import Callable
from threading import Event
from types import FrameType
from uuid import uuid4

import boto3
from restaurant_contract.event import EventEnvelope

from app.config import Settings, SimulationMode
from app.core.clock import RealtimeClock, ScaledRealtimeClock, SimulationClock
from app.core.randomness import derived_random
from app.corruption.pipeline import CorruptionPipeline
from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.inventory import InventoryState, load_initial_inventory
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.domains.restaurant.procurement import (
    ProcurementProcessor,
    load_reorder_policies,
    load_supplier_lead_time_policies,
)
from app.domains.restaurant.profile import (
    create_menu_demand_profile,
    create_store_traffic_profile,
)
from app.domains.restaurant.realtime import RestaurantRealtimeLoop
from app.domains.restaurant.sales import SalesInventoryProcessor
from app.domains.restaurant.scenarios import (
    ScenarioSchedule,
    ScenarioTrafficProfile,
    apply_initial_inventory_overrides,
    create_restaurant_scenario,
)
from app.domains.restaurant.schedule import create_restaurant_schedule
from app.factories.serializer import create_serializer
from app.factories.writer import create_local_writer
from app.traffic.controller import TrafficController
from app.writers.base import Writer
from app.writers.kinesis import KinesisWriter


class EventDispatcher:
    """Serialize each event once and deliver it immediately to configured sinks."""

    def __init__(
        self,
        serialize: Callable[[EventEnvelope], bytes],
        corruption_pipeline: CorruptionPipeline,
        local_writers: tuple[Writer, ...],
        kinesis_writer: KinesisWriter | None,
    ) -> None:
        self._serialize = serialize
        self._corruption_pipeline = corruption_pipeline
        self._local_writers = local_writers
        self._kinesis_writer = kinesis_writer

    def dispatch(self, event: EventEnvelope) -> None:
        partition_key = (
            _restaurant_partition_key(event)
            if self._kinesis_writer is not None
            else None
        )
        payload = self._serialize(event)
        for output in self._corruption_pipeline.apply(event, payload):
            for writer in self._local_writers:
                writer.write(output)
            if self._kinesis_writer is not None:
                self._kinesis_writer.write(output, partition_key or event.event_type)

    def close(self) -> None:
        for writer in self._local_writers:
            writer.close()
        if self._kinesis_writer is not None:
            self._kinesis_writer.close()


def main() -> None:
    """Run the Realtime Pipeline Test Producer.

    This entry point is a development, pipeline-integration, load, and fault
    injection tool.  It is not the future restaurant operational backend.
    """
    settings = Settings.from_env()
    if settings.mode is not SimulationMode.REALTIME:
        msg = (
            "MODE=historical is not available through app.main. "
            "Use the Historical simulator/library flow today; a dedicated "
            "Historical runner is planned. app.main supports MODE=realtime "
            "only as the Realtime Pipeline Test Producer."
        )
        raise ValueError(msg)

    stop_requested = Event()
    _install_signal_handlers(stop_requested)
    dispatcher = _create_dispatcher(settings)
    run_id = _create_run_id(settings)
    try:
        _create_realtime_loop(settings, dispatcher.dispatch, run_id).run(stop_requested)
    finally:
        dispatcher.close()


def _create_realtime_loop(
    settings: Settings, emit: Callable[[EventEnvelope], None], run_id: str
) -> RestaurantRealtimeLoop:
    master_data = load_restaurant_master_data()
    scenario = create_restaurant_scenario(settings.scenario)
    inventory = InventoryState.from_initial_inventory(
        master_data,
        apply_initial_inventory_overrides(load_initial_inventory(), scenario),
    )
    rng = random.Random(settings.seed)
    clock = _create_clock(settings)
    area_by_id = {area.area_id: area for area in master_data.areas}
    traffic_by_store = {
        store.store_id: TrafficController(
            ScenarioSchedule(store.store_id, create_restaurant_schedule(), scenario),
            ScenarioTrafficProfile(
                store.store_id,
                create_store_traffic_profile(store, area_by_id[store.area_id]),
                scenario,
            ),
        )
        for store in master_data.stores
        if store.is_active
    }
    return RestaurantRealtimeLoop(
        clock=clock,
        traffic_by_store=traffic_by_store,
        order_generator=RestaurantOrderGenerator(
            master_data,
            create_menu_demand_profile(master_data, scenario),
            rng,
            run_id,
        ),
        sales_processor=SalesInventoryProcessor(master_data, inventory, rng),
        procurement_processor=ProcurementProcessor(
            master_data,
            inventory,
            load_reorder_policies(),
            load_supplier_lead_time_policies(),
            rng,
            lead_time_delay=scenario,
        ),
        rng=rng,
        run_id=run_id,
        emit=emit,
        time_scale=settings.time_scale,
    )


def _create_run_id(settings: Settings) -> str:
    """Use an explicit reproducible ID or a fresh execution ID."""
    if settings.run_id is not None:
        return settings.run_id
    return f"{settings.mode.value}-{uuid4()}"


def _create_clock(settings: Settings) -> SimulationClock:
    realtime_clock = RealtimeClock(settings.timezone)
    if settings.time_scale == 1:
        return realtime_clock
    return ScaledRealtimeClock(realtime_clock.now(), settings.time_scale)


def _create_dispatcher(settings: Settings) -> EventDispatcher:
    serializer = create_serializer(settings.serializer)
    corruption_pipeline = CorruptionPipeline(
        settings.serializer,
        settings.corruption_rate,
        settings.corruption_types,
        derived_random(settings.seed, "corruption"),
        settings.include_corruption_label,
    )
    local_writers = tuple(
        create_local_writer(writer_name, settings.log_file)
        for writer_name in settings.writers
        if writer_name != "kinesis"
    )
    kinesis_writer = None
    if "kinesis" in settings.writers:
        kinesis_writer = KinesisWriter(
            boto3.client("kinesis", region_name=settings.aws_region),
            settings.kinesis_stream_name or "",
        )
    return EventDispatcher(
        serializer.serialize,
        corruption_pipeline,
        local_writers,
        kinesis_writer,
    )


def _restaurant_partition_key(event: EventEnvelope) -> str:
    store_id = event.data.get("store_id")
    return store_id if isinstance(store_id, str) and store_id else event.event_type


def _install_signal_handlers(stop_requested: Event) -> None:
    def request_stop(signum: int, frame: FrameType | None) -> None:
        del signum, frame
        stop_requested.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)


if __name__ == "__main__":
    main()
