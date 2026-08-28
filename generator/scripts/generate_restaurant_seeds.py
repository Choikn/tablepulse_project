"""Generate deterministic restaurant master and operational seed data."""

from __future__ import annotations

import argparse
import json
import random
from collections.abc import Iterable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

DEFAULT_AS_OF = date(2026, 8, 27)

_MENUS = (
    {"menu_id": "MENU-001", "name": "김치찌개", "category": "stew"},
    {"menu_id": "MENU-002", "name": "된장찌개", "category": "stew"},
    {"menu_id": "MENU-003", "name": "제육볶음", "category": "main"},
    {"menu_id": "MENU-004", "name": "냉면", "category": "noodle"},
    {"menu_id": "MENU-005", "name": "비빔밥", "category": "rice"},
)
_SUPPLIERS = (
    {"supplier_id": "SUP-001", "name": "한빛농산"},
    {"supplier_id": "SUP-002", "name": "새벽축산"},
    {"supplier_id": "SUP-003", "name": "다온식품"},
)
_INGREDIENTS = (
    {"ingredient_id": "ING-001", "name": "김치", "unit": "g", "supplier_id": "SUP-001"},
    {
        "ingredient_id": "ING-002",
        "name": "돼지고기",
        "unit": "g",
        "supplier_id": "SUP-002",
    },
    {"ingredient_id": "ING-003", "name": "두부", "unit": "g", "supplier_id": "SUP-001"},
    {"ingredient_id": "ING-004", "name": "대파", "unit": "g", "supplier_id": "SUP-001"},
    {"ingredient_id": "ING-005", "name": "된장", "unit": "g", "supplier_id": "SUP-003"},
    {
        "ingredient_id": "ING-006",
        "name": "애호박",
        "unit": "g",
        "supplier_id": "SUP-001",
    },
    {
        "ingredient_id": "ING-007",
        "name": "소고기",
        "unit": "g",
        "supplier_id": "SUP-002",
    },
    {
        "ingredient_id": "ING-008",
        "name": "냉면사리",
        "unit": "g",
        "supplier_id": "SUP-003",
    },
    {
        "ingredient_id": "ING-009",
        "name": "냉면육수",
        "unit": "ml",
        "supplier_id": "SUP-003",
    },
    {"ingredient_id": "ING-010", "name": "밥", "unit": "g", "supplier_id": "SUP-003"},
    {
        "ingredient_id": "ING-011",
        "name": "계란",
        "unit": "each",
        "supplier_id": "SUP-001",
    },
)
_RECIPES = (
    {"menu_id": "MENU-001", "ingredient_id": "ING-001", "quantity": 150},
    {"menu_id": "MENU-001", "ingredient_id": "ING-002", "quantity": 100},
    {"menu_id": "MENU-001", "ingredient_id": "ING-003", "quantity": 50},
    {"menu_id": "MENU-001", "ingredient_id": "ING-004", "quantity": 10},
    {"menu_id": "MENU-002", "ingredient_id": "ING-003", "quantity": 100},
    {"menu_id": "MENU-002", "ingredient_id": "ING-004", "quantity": 10},
    {"menu_id": "MENU-002", "ingredient_id": "ING-005", "quantity": 30},
    {"menu_id": "MENU-002", "ingredient_id": "ING-006", "quantity": 80},
    {"menu_id": "MENU-003", "ingredient_id": "ING-002", "quantity": 180},
    {"menu_id": "MENU-003", "ingredient_id": "ING-004", "quantity": 15},
    {"menu_id": "MENU-003", "ingredient_id": "ING-006", "quantity": 80},
    {"menu_id": "MENU-004", "ingredient_id": "ING-004", "quantity": 10},
    {"menu_id": "MENU-004", "ingredient_id": "ING-008", "quantity": 200},
    {"menu_id": "MENU-004", "ingredient_id": "ING-009", "quantity": 400},
    {"menu_id": "MENU-005", "ingredient_id": "ING-006", "quantity": 60},
    {"menu_id": "MENU-005", "ingredient_id": "ING-007", "quantity": 80},
    {"menu_id": "MENU-005", "ingredient_id": "ING-010", "quantity": 250},
    {"menu_id": "MENU-005", "ingredient_id": "ING-011", "quantity": 1},
)
_SUPPLIER_LEAD_TIMES = (
    {"supplier_id": "SUP-001", "lead_time_days": 2},
    {"supplier_id": "SUP-002", "lead_time_days": 3},
    {"supplier_id": "SUP-003", "lead_time_days": 1},
)
_MENU_BASE_PRICES = {
    "MENU-001": 9000,
    "MENU-002": 8500,
    "MENU-003": 10000,
    "MENU-004": 9500,
    "MENU-005": 9000,
}
_INGREDIENT_TARGETS = {
    "ING-001": 50000,
    "ING-002": 40000,
    "ING-003": 30000,
    "ING-004": 10000,
    "ING-005": 10000,
    "ING-006": 30000,
    "ING-007": 30000,
    "ING-008": 30000,
    "ING-009": 60000,
    "ING-010": 50000,
    "ING-011": 500,
}
_COMMERCIAL_TYPES = (
    "office_commercial",
    "residential",
    "mixed",
    "university",
    "tourist",
)
_AREA_BASELINES = {
    "office_commercial": (1.25, 0.78, 1.35, 0.95),
    "residential": (0.88, 1.20, 0.88, 1.20),
    "mixed": (1.05, 1.05, 1.05, 1.08),
    "university": (1.10, 0.90, 1.15, 1.00),
    "tourist": (1.00, 1.18, 0.95, 1.18),
}
_SIZE_FACTORS = {"small": 0.80, "medium": 1.00, "large": 1.25}
_SEAT_RANGES = {"small": (20, 40), "medium": (41, 80), "large": (81, 140)}
_PRICE_FACTORS = {
    "office_commercial": 1.02,
    "residential": 0.98,
    "mixed": 1.00,
    "university": 0.97,
    "tourist": 1.06,
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stores", type=int, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--as-of", type=_parse_date, default=DEFAULT_AS_OF)
    args = parser.parse_args()
    generate_restaurant_seeds(args.stores, args.seed, args.output, args.as_of)


def generate_restaurant_seeds(
    store_count: int, seed: int, output: Path, as_of: date = DEFAULT_AS_OF
) -> None:
    """Write deterministic seed files; Area demand values are synthetic baselines."""
    if store_count < 1:
        msg = "stores must be at least 1"
        raise ValueError(msg)
    rng = random.Random(seed)
    areas = _generate_areas(store_count, rng)
    stores = _generate_stores(store_count, areas, rng, as_of)
    store_menus = _generate_store_menus(stores, areas, rng)
    initial_inventory, reorder_policies = _generate_operational_seeds(
        stores, areas, store_menus
    )
    documents = {
        "areas": areas,
        "stores": stores,
        "menus": list(_MENUS),
        "store_menus": store_menus,
        "ingredients": list(_INGREDIENTS),
        "recipes": list(_RECIPES),
        "suppliers": list(_SUPPLIERS),
        "initial_inventory": initial_inventory,
        "reorder_policies": reorder_policies,
        "supplier_lead_times": list(_SUPPLIER_LEAD_TIMES),
    }
    output.mkdir(parents=True, exist_ok=True)
    for name, records in documents.items():
        _write_document(output / f"{name}.json", name, records)


def _generate_areas(store_count: int, rng: random.Random) -> list[dict[str, object]]:
    area_count = min(30, max(1, (store_count + 3) // 4))
    districts = ("강남", "마포", "성수", "종로", "송파", "영등포", "관악", "용산")
    areas = []
    for index in range(area_count):
        commercial_type = _COMMERCIAL_TYPES[index % len(_COMMERCIAL_TYPES)]
        baseline = _AREA_BASELINES[commercial_type]
        variation = tuple(rng.choice((-0.05, 0.0, 0.05)) for _ in range(4))
        areas.append(
            {
                "area_id": f"AREA-{index + 1:03d}",
                "region": "서울",
                "district": districts[index % len(districts)],
                "commercial_type": commercial_type,
                "weekday_demand_index": baseline[0] + variation[0],
                "weekend_demand_index": baseline[1] + variation[1],
                "lunch_demand_index": baseline[2] + variation[2],
                "dinner_demand_index": baseline[3] + variation[3],
            }
        )
    for field_name in (
        "weekday_demand_index",
        "weekend_demand_index",
        "lunch_demand_index",
        "dinner_demand_index",
    ):
        average = sum(float(area[field_name]) for area in areas) / len(areas)
        for area in areas:
            area[field_name] = round(float(area[field_name]) / average, 2)
    return areas


def _generate_stores(
    store_count: int,
    areas: list[dict[str, object]],
    rng: random.Random,
    as_of: date,
) -> list[dict[str, object]]:
    recent_count = max(1, store_count // 10)
    sizes = ("medium", "small", "large")
    stores = []
    for index in range(store_count):
        store_size = sizes[index % len(sizes)]
        lower, upper = _SEAT_RANGES[store_size]
        is_recent = index >= store_count - recent_count
        age_days = rng.randint(20, 90) if is_recent else rng.randint(365 * 2, 365 * 7)
        area = areas[index % len(areas)]
        stores.append(
            {
                "store_id": f"STORE-{index + 1:03d}",
                "name": f"{area['district']} {index + 1}호점",
                "area_id": area["area_id"],
                "store_size": store_size,
                "seat_count": rng.randint(lower, upper),
                "opened_at": (as_of - timedelta(days=age_days)).isoformat(),
                "is_active": True,
            }
        )
    return stores


def _generate_store_menus(
    stores: list[dict[str, object]],
    areas: list[dict[str, object]],
    rng: random.Random,
) -> list[dict[str, object]]:
    area_by_id = {str(area["area_id"]): area for area in areas}
    records = []
    for store in stores:
        menu_ids = _menu_ids_for_size(str(store["store_size"]))
        area = area_by_id[str(store["area_id"])]
        price_factor = _PRICE_FACTORS[str(area["commercial_type"])]
        for menu_id in menu_ids:
            variation = rng.choice((-100, 0, 100))
            price = max(
                1000,
                int(
                    round((_MENU_BASE_PRICES[menu_id] * price_factor + variation) / 100)
                )
                * 100,
            )
            records.append(
                {
                    "store_id": store["store_id"],
                    "menu_id": menu_id,
                    "unit_price": price,
                    "is_active": True,
                }
            )
    return records


def _menu_ids_for_size(store_size: str) -> tuple[str, ...]:
    if store_size == "small":
        return ("MENU-001", "MENU-002", "MENU-003")
    return tuple(menu["menu_id"] for menu in _MENUS)


def _generate_operational_seeds(
    stores: list[dict[str, object]],
    areas: list[dict[str, object]],
    store_menus: list[dict[str, object]],
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    area_by_id = {str(area["area_id"]): area for area in areas}
    recipes_by_menu: dict[str, list[str]] = {}
    for recipe in _RECIPES:
        recipes_by_menu.setdefault(str(recipe["menu_id"]), []).append(
            str(recipe["ingredient_id"])
        )
    active_menus_by_store: dict[str, set[str]] = {}
    for store_menu in store_menus:
        if store_menu["is_active"]:
            active_menus_by_store.setdefault(str(store_menu["store_id"]), set()).add(
                str(store_menu["menu_id"])
            )

    inventory = []
    policies = []
    for store in stores:
        store_id = str(store["store_id"])
        area = area_by_id[str(store["area_id"])]
        area_factor = (
            sum(
                float(area[field_name])
                for field_name in (
                    "weekday_demand_index",
                    "weekend_demand_index",
                    "lunch_demand_index",
                    "dinner_demand_index",
                )
            )
            / 4
        )
        sizing_factor = _SIZE_FACTORS[str(store["store_size"])] * area_factor
        ingredient_ids = sorted(
            ingredient_id
            for menu_id in active_menus_by_store[store_id]
            for ingredient_id in recipes_by_menu[menu_id]
        )
        for ingredient_id in dict.fromkeys(ingredient_ids):
            target_quantity = _scaled_target(ingredient_id, sizing_factor)
            inventory.append(
                {
                    "store_id": store_id,
                    "ingredient_id": ingredient_id,
                    "quantity": target_quantity,
                }
            )
            policies.append(
                {
                    "store_id": store_id,
                    "ingredient_id": ingredient_id,
                    "reorder_point": _reorder_point(target_quantity),
                    "target_quantity": target_quantity,
                }
            )
    return inventory, policies


def _scaled_target(ingredient_id: str, sizing_factor: float) -> int:
    base = _INGREDIENT_TARGETS[ingredient_id]
    step = 10 if ingredient_id == "ING-011" else 100
    return max(step * 2, int(round(base * sizing_factor / step)) * step)


def _reorder_point(target_quantity: int) -> int:
    return max(1, int(round(target_quantity * 0.2)))


def _write_document(path: Path, key: str, records: Iterable[dict[str, object]]) -> None:
    document: dict[str, Any] = {key: list(records)}
    path.write_text(
        json.dumps(document, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def _parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        msg = "--as-of must be an ISO-8601 date"
        raise argparse.ArgumentTypeError(msg) from error


if __name__ == "__main__":
    main()
