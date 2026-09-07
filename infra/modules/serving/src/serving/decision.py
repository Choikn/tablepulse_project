"""Dashboard decision projection (``docs/data-processing/05-decision-serving.md``).

Inventory current quantity is read only from Flink's DynamoDB projection.
Materialized Gold rows provide an optional historical forecast signal and
provenance; they are never used to reconstruct or overwrite current quantity.
Operational config (lead time/buffer/coverage) is read from the reference JSON.

settlement 없는 재료(``settlement_version == 0``)는
``current_quantity_projection`` 이 상대값(합류 후 delta)이므로 절대 재고로
노출하지 않고 ``degraded`` 로 표시한다.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

_ZERO = Decimal("0")
_KST = ZoneInfo("Asia/Seoul")

_DEFAULT_CONFIG = {
    "default_lead_time_hours": 24,
    "safety_buffer_hours": 6,
    "target_coverage_hours": 48,
    "forecast_horizon_hours": 12,
}


def _f(v: Decimal | None) -> float | None:
    return float(v) if v is not None else None


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def _dec(v: object, default: str) -> Decimal:
    try:
        return Decimal(str(v))
    except Exception:  # noqa: BLE001
        return Decimal(default)


def _risk(
    *,
    current_qty: Decimal | None,
    hours_to_depletion: Decimal | None,
    lead_time_h: Decimal,
    safety_buffer_h: Decimal,
    forecast_ready: bool,
) -> str:
    if current_qty is not None and current_qty <= 0:
        return "OUT_OF_STOCK"
    if not forecast_ready:
        return "UNKNOWN"
    if hours_to_depletion is None:
        return "NORMAL"
    if hours_to_depletion <= lead_time_h:
        return "CRITICAL"
    if hours_to_depletion <= lead_time_h + safety_buffer_h:
        return "HIGH"
    return "NORMAL"


def compute_ingredient(
    inv: dict, reference: dict, now: datetime, baseline: dict | None = None
) -> dict:
    cfg = {**_DEFAULT_CONFIG, **reference.get("config", {})}
    meta = reference.get("ingredients", {}).get(inv["ingredient_id"], {})

    lead_time_h = _dec(
        meta.get("lead_time_hours", cfg["default_lead_time_hours"]),
        str(cfg["default_lead_time_hours"]),
    )
    safety_h = _dec(cfg["safety_buffer_hours"], "6")
    target_cov_h = _dec(cfg["target_coverage_hours"], "48")

    # recent_consumption_quantity_1h 는 최근 1시간 소비량 합 → 그대로 시간당 rate
    recent_rate = inv.get("recent_consumption_quantity_1h")
    baseline_rate = (baseline or {}).get("baseline_rate")
    if recent_rate is not None and baseline_rate is not None:
        forecast_rate = (recent_rate + baseline_rate) / Decimal("2")
        forecast_method = "baseline_blend"
    elif baseline_rate is not None:
        forecast_rate = baseline_rate
        forecast_method = "baseline_only"
    else:
        forecast_rate = recent_rate if recent_rate is not None else _ZERO
        forecast_method = "realtime_only"
    forecast_ready = recent_rate is not None or baseline_rate is not None

    # current_quantity_projection의 근거:
    #   settled     = Settlement이 Bronze 대조로 확정한 절대값
    #   provisional = 최신 contiguous 이벤트의 remaining_quantity (self-served 앵커)
    #   none/None   = 아직 재고 이벤트를 못 받음 → 절대 재고 미확정
    basis = inv.get("quantity_basis", "none")
    if basis == "none" and inv["settlement_version"] > 0:
        basis = "settled"  # quantity_basis 없는 구버전 행 호환
    proj = inv["current_quantity_projection"]
    if basis in ("settled", "provisional") and proj is not None:
        current_qty = proj
        data_quality = "ok" if basis == "settled" else "provisional"
    else:
        current_qty = None
        data_quality = "degraded"

    hours_to_depletion: Decimal | None = None
    depletion_at: datetime | None = None
    if current_qty is not None and forecast_rate > 0:
        hours_to_depletion = current_qty / forecast_rate
        depletion_at = now + timedelta(hours=float(hours_to_depletion))

    risk = _risk(
        current_qty=current_qty,
        hours_to_depletion=hours_to_depletion,
        lead_time_h=lead_time_h,
        safety_buffer_h=safety_h,
        forecast_ready=forecast_ready,
    )

    result = {
        "ingredient_id": inv["ingredient_id"],
        "ingredient_name": meta.get("name", inv["ingredient_id"]),
        "unit": inv["unit"] or meta.get("unit", ""),
        "data_quality": data_quality,
        "current_quantity": _f(current_qty),
        "consumption_rate_per_hour": _f(forecast_rate) if forecast_ready else None,
        "recent_consumption_quantity_1h": _f(recent_rate),
        "historical_baseline_rate": _f(baseline_rate),
        "baseline_source": (baseline or {}).get("baseline_source") or "REALTIME_ONLY",
        "forecast_method": forecast_method,
        "baseline_updated_at": (baseline or {}).get("baseline_updated_at"),
        "processing_run_id": (baseline or {}).get("processing_run_id"),
        "expected_depletion_at": _iso(depletion_at),
        "last_receipt_at": inv["last_receipt_at"],
        "stockout_risk": risk,
        "updated_at": inv["provisional_updated_at"],
    }

    if risk in ("OUT_OF_STOCK", "CRITICAL", "HIGH") and current_qty is not None:
        target_qty = forecast_rate * target_cov_h
        # outstanding_incoming_quantity 는 아직 미지원 → 0
        recommended = max(_ZERO, target_qty - current_qty)
        recommended_at = (
            depletion_at - timedelta(hours=float(lead_time_h + safety_h))
            if depletion_at is not None
            else None
        )
        result["recommended_quantity"] = _f(recommended)
        result["recommended_order_at"] = _iso(recommended_at)

    return result


def build_dashboard(
    store_id: str, parsed: dict, reference: dict, now: datetime
) -> dict:
    ing_ref = reference.get("ingredients", {})
    menu_ref = reference.get("menus", {})

    local_now = now.astimezone(_KST)
    baseline_map = parsed.get("baselines", {})
    ingredients = [
        compute_ingredient(
            inv,
            reference,
            now,
            baseline_map.get(
                (
                    inv["ingredient_id"],
                    local_now.isoweekday(),
                    local_now.hour,
                )
            ),
        )
        for inv in parsed["inventory"]
        if inv["ingredient_id"]
    ]
    _risk_order = {
        "OUT_OF_STOCK": 0,
        "CRITICAL": 1,
        "HIGH": 2,
        "NORMAL": 3,
        "UNKNOWN": 4,
    }
    ingredients.sort(key=lambda x: _risk_order.get(x["stockout_risk"], 9))

    menus = [
        {
            "menu_id": m["menu_id"],
            "menu_name": menu_ref.get(m["menu_id"], {}).get("name", m["menu_id"]),
            "quantity_sold": m["today_quantity_sold"],
            "order_count": m["today_order_count"],
            "sales_amount": m["today_sales_amount"],
        }
        for m in parsed["menus"]
        if m["menu_id"]
    ]
    menus.sort(key=lambda x: x["sales_amount"], reverse=True)

    reorder = [
        {
            "ingredient_name": i["ingredient_name"],
            "unit": i["unit"],
            "recommended_quantity": i["recommended_quantity"],
            "recommended_order_at": i["recommended_order_at"],
        }
        for i in ingredients
        if "recommended_quantity" in i
    ]

    sales = parsed["sales"] or {
        "today_order_count": 0,
        "today_sales_amount": 0,
        "recent_order_count_5m": 0,
        "provisional_updated_at": None,
    }

    return {
        "store_id": store_id,
        "store_name": reference.get("store", {}).get("name", store_id),
        "generated_at": now.isoformat(),
        "sales": {
            "today_order_count": sales["today_order_count"],
            "today_sales_amount": sales["today_sales_amount"],
            "recent_order_count_5m": sales["recent_order_count_5m"],
            "updated_at": sales["provisional_updated_at"],
        },
        "menus": menus,
        "ingredients": ingredients,
        "reorder": reorder,
        "_meta": {
            "reference_loaded": bool(ing_ref or menu_ref),
            "ingredients_settled": sum(
                1 for i in parsed["inventory"] if i["settlement_version"] > 0
            ),
            "ingredients_total": len(parsed["inventory"]),
        },
    }
