"""Shared low-latency Decision response assembly for serving handlers."""

from __future__ import annotations

from datetime import datetime

from .decision import build_dashboard


def build_decision_payload(
    store_id: str, parsed: dict, reference: dict, now: datetime
) -> dict:
    projection = build_dashboard(store_id, parsed, reference, now)
    items = []
    for item in projection["ingredients"]:
        # Preserve the TRE-41 response names while retaining the serving names.
        item = dict(item)
        item["recommended_order_quantity"] = item.get("recommended_quantity")
        item["recent_consumption_rate_1h"] = item.get(
            "recent_consumption_quantity_1h"
        )
        item["freshness_status"] = {
            "ok": "FRESH",
            "provisional": "DEGRADED",
            "degraded": "STALE",
        }.get(item.get("data_quality"), "STALE")
        items.append(item)
    return {
        "store_id": store_id,
        "as_of": projection["generated_at"],
        "items": items,
        "decision_source": "TRE-39_DECISION_CORE",
        "baseline_processing_run_id": (
            (parsed.get("gold_pointer") or {}).get("processing_run_id")
        ),
    }
