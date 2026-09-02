"""Stream a generated multi-Store Historical run without retaining events."""

from __future__ import annotations

import argparse
import time
import tracemalloc
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from app.core.clock import HistoricalClock
from app.domains.restaurant.generator import RestaurantOrderGenerator
from app.domains.restaurant.historical import (
    RestaurantHistoricalGenerator,
    create_historical_inventory_state,
    create_historical_rngs,
)
from app.domains.restaurant.inventory import load_initial_inventory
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
from app.domains.restaurant.sales import SalesInventoryProcessor
from app.domains.restaurant.scenarios import (
    ScenarioSchedule,
    ScenarioTrafficProfile,
    create_restaurant_scenario,
)
from app.domains.restaurant.schedule import create_restaurant_schedule
from app.traffic.controller import TrafficController
from app.traffic.profile import TrafficProfile


class _ScaledTrafficProfile:
    def __init__(self, base_profile: TrafficProfile, scale: float) -> None:
        self._base_profile = base_profile
        self._scale = scale

    def rate_at(self, simulation_time: datetime) -> float:
        return self._base_profile.rate_at(simulation_time) * self._scale


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed-dir", type=Path, required=True)
    parser.add_argument("--days", type=int, required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--start-at", default="2026-01-01T00:00:00+09:00")
    parser.add_argument("--snapshot", type=Path)
    parser.add_argument("--no-tracemalloc", action="store_true")
    parser.add_argument("--traffic-rate-scale", type=float, default=1.0)
    parser.add_argument("--interval-minutes", type=int, default=1)
    args = parser.parse_args()
    if args.days < 1:
        parser.error("--days must be at least 1")
    if args.traffic_rate_scale <= 0:
        parser.error("--traffic-rate-scale must be positive")
    if args.interval_minutes < 1:
        parser.error("--interval-minutes must be at least 1")

    start_at = datetime.fromisoformat(args.start_at)
    if start_at.tzinfo is None or start_at.utcoffset() is None:
        parser.error("--start-at must include timezone information")
    end_at = (
        start_at + timedelta(days=args.days) - timedelta(minutes=args.interval_minutes)
    )
    simulator = _create_simulator(
        args.seed_dir,
        start_at,
        end_at,
        args.seed,
        args.traffic_rate_scale,
        args.interval_minutes,
    )

    event_counts: Counter[str] = Counter()
    ordered_store_ids: set[str] = set()
    if not args.no_tracemalloc:
        tracemalloc.start()
    started = time.perf_counter()
    for event in simulator.generate():
        event_counts[event.event_type] += 1
        if event.event_type == "order_created":
            store_id = event.data["store_id"]
            if isinstance(store_id, str):
                ordered_store_ids.add(store_id)
    elapsed_seconds = time.perf_counter() - started
    peak_bytes = 0
    if not args.no_tracemalloc:
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

    snapshot = simulator.final_snapshot()
    if args.snapshot is not None:
        snapshot.write(args.snapshot)
    print(
        f"days={args.days} interval_minutes={args.interval_minutes} "
        f"events={sum(event_counts.values())} "
        f"by_type={dict(event_counts)} order_store_count={len(ordered_store_ids)} "
        f"active_store_count={len({item.store_id for item in snapshot.inventory})} "
        f"pending_po_count={len(snapshot.pending_purchase_orders)} "
        f"elapsed_seconds={elapsed_seconds:.3f} peak_traced_bytes={peak_bytes}"
    )


def _create_simulator(
    seed_dir: Path,
    start_at: datetime,
    end_at: datetime,
    seed: int,
    traffic_rate_scale: float,
    interval_minutes: int,
) -> RestaurantHistoricalGenerator:
    run_id = "scale"
    master_data = load_restaurant_master_data(seed_dir)
    inventory, lifecycle = create_historical_inventory_state(
        master_data, load_initial_inventory(seed_dir / "initial_inventory.json")
    )
    rng, traffic_rng, arrival_rng = create_historical_rngs(seed)
    scenario = create_restaurant_scenario("normal")
    area_by_id = {area.area_id: area for area in master_data.areas}
    traffic_by_store = {
        store.store_id: TrafficController(
            ScenarioSchedule(store.store_id, create_restaurant_schedule(), scenario),
            ScenarioTrafficProfile(
                store.store_id,
                _ScaledTrafficProfile(
                    create_store_traffic_profile(store, area_by_id[store.area_id]),
                    traffic_rate_scale,
                ),
                scenario,
            ),
        )
        for store in master_data.stores
        if store.is_active
    }
    return RestaurantHistoricalGenerator(
        HistoricalClock(start_at, end_at),
        traffic_by_store,
        RestaurantOrderGenerator(
            master_data, create_menu_demand_profile(master_data, scenario), rng, run_id
        ),
        SalesInventoryProcessor(master_data, inventory, rng),
        ProcurementProcessor(
            master_data,
            inventory,
            load_reorder_policies(seed_dir / "reorder_policies.json"),
            load_supplier_lead_time_policies(seed_dir / "supplier_lead_times.json"),
            rng,
            lead_time_delay=scenario,
        ),
        rng,
        run_id,
        interval=timedelta(minutes=interval_minutes),
        store_lifecycle=lifecycle,
        traffic_rng=traffic_rng,
        arrival_rng=arrival_rng,
    )


if __name__ == "__main__":
    main()
