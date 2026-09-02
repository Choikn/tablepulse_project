"""Materialize one Historical simulation as JSONL Event History and a Snapshot."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from app.core.clock import HistoricalClock
from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.historical import (
    RestaurantHistoricalGenerator,
    create_historical_inventory_state,
    create_historical_rngs,
)
from app.domains.restaurant.inventory import load_initial_inventory
from app.domains.restaurant.master_data import (
    DEFAULT_SEED_DIR,
    load_restaurant_master_data,
)
from app.domains.restaurant.procurement import (
    ProcurementProcessor,
    load_reorder_policies,
    load_supplier_lead_time_policies,
)
from app.domains.restaurant.profile import (
    create_menu_demand_profile,
    create_store_traffic_profile,
)
from app.domains.restaurant.sales import SalesInventoryProcessor
from app.domains.restaurant.scenarios import (
    ScenarioName,
    ScenarioSchedule,
    ScenarioTrafficProfile,
    apply_initial_inventory_overrides,
    create_restaurant_scenario,
)
from app.domains.restaurant.schedule import create_restaurant_schedule
from app.factories.serializer import create_serializer
from app.factories.writer import create_local_writer
from app.traffic.controller import TrafficController

DEFAULT_OUTPUT_DIR = Path("output") / "historical"
DEFAULT_START_AT = "2026-01-01T00:00:00+09:00"


@dataclass(frozen=True, slots=True)
class HistoricalRunResult:
    """Paths and aggregate output for one completed Historical run."""

    run_id: str
    run_dir: Path
    event_count: int


def main() -> None:
    args = _parse_args()
    result = run_historical(
        seed_dir=args.seed_dir,
        output_dir=args.output_dir,
        run_id=args.run_id or _default_run_id(),
        start_at=_parse_datetime(args.start_at, "--start-at"),
        days=args.days,
        interval=timedelta(minutes=args.interval_minutes),
        seed=args.seed,
        scenario_name=args.scenario,
    )
    print(
        f"run_id={result.run_id} events={result.event_count} "
        f"events_path={result.run_dir / 'events.jsonl'} "
        f"snapshot_path={result.run_dir / 'snapshot.json'}"
    )


def run_historical(
    *,
    seed_dir: Path,
    output_dir: Path,
    run_id: str,
    start_at: datetime,
    days: int,
    interval: timedelta,
    seed: int,
    scenario_name: str,
) -> HistoricalRunResult:
    """Stream one run into an incomplete directory and publish it on success."""
    _validate_arguments(run_id, start_at, days, interval)
    run_dir = output_dir / run_id
    incomplete_dir = output_dir / f".{run_id}.incomplete"
    if run_dir.exists() or incomplete_dir.exists():
        msg = f"Historical output already exists for run_id: {run_id}"
        raise FileExistsError(msg)

    end_at = start_at + timedelta(days=days) - interval
    simulator = _create_simulator(
        seed_dir=seed_dir,
        start_at=start_at,
        end_at=end_at,
        seed=seed,
        run_id=run_id,
        scenario_name=scenario_name,
        interval=interval,
    )
    events_path = incomplete_dir / "events.jsonl"
    snapshot_path = incomplete_dir / "snapshot.json"
    incomplete_dir.mkdir(parents=True)

    serializer = create_serializer("json")
    writer = create_local_writer("file", events_path)
    event_count = 0
    try:
        for event in simulator.generate():
            writer.write(serializer.serialize(event))
            event_count += 1
    finally:
        writer.close()

    # final_snapshot() is valid only after the same event stream completed.
    simulator.final_snapshot().write(snapshot_path)
    incomplete_dir.rename(run_dir)
    return HistoricalRunResult(run_id, run_dir, event_count)


def _create_simulator(
    *,
    seed_dir: Path,
    start_at: datetime,
    end_at: datetime,
    seed: int,
    run_id: str,
    scenario_name: str,
    interval: timedelta,
) -> RestaurantHistoricalGenerator:
    master_data = load_restaurant_master_data(seed_dir)
    scenario = create_restaurant_scenario(scenario_name)
    initial_inventory = apply_initial_inventory_overrides(
        load_initial_inventory(seed_dir / "initial_inventory.json"), scenario
    )
    inventory, lifecycle = create_historical_inventory_state(
        master_data, initial_inventory
    )
    rng, traffic_rng, arrival_rng = create_historical_rngs(seed)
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
    return RestaurantHistoricalGenerator(
        clock=HistoricalClock(start_at, end_at),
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
            load_reorder_policies(seed_dir / "reorder_policies.json"),
            load_supplier_lead_time_policies(seed_dir / "supplier_lead_times.json"),
            rng,
            lead_time_delay=scenario,
        ),
        rng=rng,
        run_id=run_id,
        interval=interval,
        store_lifecycle=lifecycle,
        traffic_rng=traffic_rng,
        arrival_rng=arrival_rng,
    )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed-dir", type=Path, default=DEFAULT_SEED_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--run-id")
    parser.add_argument("--start-at", default=DEFAULT_START_AT)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--interval-minutes", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--scenario",
        choices=tuple(item.value for item in ScenarioName),
        default="normal",
    )
    return parser.parse_args()


def _validate_arguments(
    run_id: str, start_at: datetime, days: int, interval: timedelta
) -> None:
    if not run_id:
        raise ValueError("run_id must not be empty")
    if start_at.tzinfo is None or start_at.utcoffset() is None:
        raise ValueError("start_at must include timezone information")
    if days < 1:
        raise ValueError("days must be at least 1")
    if interval <= timedelta():
        raise ValueError("interval must be positive")
    if timedelta(days=days) % interval != timedelta():
        raise ValueError("days must align with interval")


def _parse_datetime(value: str, option_name: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise ValueError(f"{option_name} must be an ISO-8601 datetime") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{option_name} must include timezone information")
    return parsed


def _default_run_id() -> str:
    timestamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    return f"historical-{timestamp}-{uuid4().hex[:8]}"


if __name__ == "__main__":
    main()
