"""realtime single-table Query 결과 → dataset별 파싱 (순수 함수).

Query 는 ``PK = STORE#<store_id>`` 로 한 번만 하면
``inventory_realtime_state`` / ``store_realtime_sales`` / ``store_menu_realtime_sales``
가 전부 딸려온다. ``RECON#`` 행은 PK가 달라서 안 딸려옴 (의도됨 — 점주와 무관).
"""

from __future__ import annotations

from decimal import Decimal


def _n(v: dict | None) -> Decimal | None:
    return Decimal(v["N"]) if v and "N" in v else None


def _int(v: dict | None) -> int:
    n = _n(v)
    return int(n) if n is not None else 0


def _s(v: dict | None) -> str | None:
    if v and "S" in v:
        return v["S"]
    if v and v.get("NULL"):
        return None
    return None


def parse_store_items(items: list[dict]) -> dict:
    out: dict = {
        "inventory": [],
        "sales": None,
        "menus": [],
        "baselines": {},
        "gold_pointer": None,
        "batch_sales": [],
    }
    for it in items:
        dataset = _s(it.get("dataset"))
        if dataset == "inventory_realtime_state":
            out["inventory"].append(
                {
                    "ingredient_id": _s(it.get("ingredient_id")),
                    "current_quantity_projection": _n(
                        it.get("current_quantity_projection")
                    ),
                    "quantity_basis": _s(it.get("quantity_basis")) or "none",
                    "unit": _s(it.get("unit")),
                    "recent_consumption_quantity_1h": _n(
                        it.get("recent_consumption_quantity_1h")
                    ),
                    "last_receipt_at": _s(it.get("last_receipt_at")),
                    "settlement_version": _int(it.get("settlement_version")),
                    "settled_quantity": _n(it.get("settled_quantity")),
                    "last_applied_sequence": _int(it.get("last_applied_sequence")),
                    "provisional_updated_at": _s(it.get("provisional_updated_at")),
                }
            )
        elif dataset == "store_realtime_sales":
            out["sales"] = {
                "today_order_count": _int(it.get("today_order_count")),
                "today_sales_amount": _int(it.get("today_sales_amount")),
                "recent_order_count_5m": _int(it.get("recent_order_count_5m")),
                "business_day": _s(it.get("business_day")),
                "provisional_updated_at": _s(it.get("provisional_updated_at")),
            }
        elif dataset == "store_menu_realtime_sales":
            out["menus"].append(
                {
                    "menu_id": _s(it.get("menu_id")),
                    "today_quantity_sold": _int(it.get("today_quantity_sold")),
                    "today_order_count": _int(it.get("today_order_count")),
                    "today_sales_amount": _int(it.get("today_sales_amount")),
                    "business_day": _s(it.get("business_day")),
                }
            )
        elif dataset == "gold_serving_pointer":
            out["gold_pointer"] = {
                "processing_run_id": _s(it.get("processing_run_id")),
                "gold_as_of": _s(it.get("gold_as_of")),
            }
        elif dataset == "gold_ingredient_baseline":
            key = (
                _s(it.get("ingredient_id")),
                _int(it.get("day_of_week")),
                _int(it.get("hour_of_day")),
            )
            out["baselines"][key] = {
                "baseline_rate": _n(it.get("baseline_rate")),
                "baseline_source": _s(it.get("baseline_source")),
                "baseline_sample_days": _int(it.get("baseline_sample_days")),
                "baseline_observation_count": _int(
                    it.get("baseline_observation_count")
                ),
                "baseline_updated_at": _s(it.get("baseline_updated_at")),
                "processing_run_id": _s(it.get("processing_run_id")),
                "gold_as_of": _s(it.get("gold_as_of")),
            }
        elif dataset == "batch_store_daily_performance":
            out["batch_sales"].append(
                {
                    "business_date": _s(it.get("business_date")),
                    "order_count": _int(it.get("order_count")),
                    "sales_amount": _n(it.get("sales_amount")),
                    "menu_quantity_sold": _int(it.get("menu_quantity_sold")),
                    "processing_run_id": _s(it.get("processing_run_id")),
                }
            )
    pointer_run = (out.get("gold_pointer") or {}).get("processing_run_id")
    if pointer_run:
        out["baselines"] = {
            key: value
            for key, value in out["baselines"].items()
            if value.get("processing_run_id") == pointer_run
        }
    else:
        out["baselines"] = {}
    return out
