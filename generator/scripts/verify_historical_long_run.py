"""Run a streaming six-month or one-year Historical generation smoke check.

This is intentionally outside the unit-test suite: it never materializes the
event stream and reports only aggregate counts and tracemalloc's peak.
"""

from __future__ import annotations

import argparse
import tracemalloc
from collections import Counter
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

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


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--months", type=int, choices=(6, 12), default=12)
    args = parser.parse_args()
    start_at = datetime(2025, 1, 1, tzinfo=ZoneInfo("Asia/Seoul"))
    end_at = _end_at(start_at, args.months)
    simulator = _simulator(start_at, end_at)

    counts: Counter[str] = Counter()
    menu_counts_by_season: dict[str, Counter[str]] = {}
    tracemalloc.start()
    for event in simulator.generate():
        counts[event.event_type] += 1
        if event.event_type == "order_created":
            season = event.occurred_at.month
            items = event.data["items"]
            if isinstance(items, list):
                for item in items:
                    if isinstance(item, dict) and isinstance(item.get("menu_id"), str):
                        menu_counts_by_season.setdefault(str(season), Counter())[
                            item["menu_id"]
                        ] += 1
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    print(
        f"months={args.months} events={sum(counts.values())} "
        f"by_type={dict(counts)} menu_counts_by_month={menu_counts_by_season} "
        f"peak_traced_bytes={peak}"
    )


def _end_at(start_at: datetime, months: int) -> datetime:
    year = start_at.year + (start_at.month - 1 + months) // 12
    month = (start_at.month - 1 + months) % 12 + 1
    return start_at.replace(year=year, month=month) - timedelta(minutes=1)


def _simulator(start_at: datetime, end_at: datetime) -> RestaurantHistoricalGenerator:
    run_id = "long-run"
    master_data = load_restaurant_master_data()
    inventory, lifecycle = create_historical_inventory_state(
        master_data, load_initial_inventory()
    )
    rng, traffic_rng, arrival_rng = create_historical_rngs(42)
    scenario = create_restaurant_scenario("normal")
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
        HistoricalClock(start_at, end_at),
        traffic_by_store,
        RestaurantOrderGenerator(
            master_data, create_menu_demand_profile(master_data, scenario), rng, run_id
        ),
        SalesInventoryProcessor(master_data, inventory, rng),
        ProcurementProcessor(
            master_data,
            inventory,
            load_reorder_policies(),
            load_supplier_lead_time_policies(),
            rng,
        ),
        rng,
        run_id,
        store_lifecycle=lifecycle,
        traffic_rng=traffic_rng,
        arrival_rng=arrival_rng,
    )


if __name__ == "__main__":
    main()
