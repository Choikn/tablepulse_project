"""Stockout risk rules for TRE-39."""

from __future__ import annotations

from decimal import Decimal


def assess_risk(
    *,
    current_quantity: Decimal,
    forecast_rate: Decimal | None,
    lead_time_hours: Decimal,
    safety_buffer_hours: Decimal,
) -> str:
    if current_quantity <= 0:
        return "OUT_OF_STOCK"
    if forecast_rate is None or forecast_rate < 0:
        return "UNKNOWN"
    if forecast_rate == 0:
        return "NORMAL"
    hours = current_quantity / forecast_rate
    if hours <= lead_time_hours:
        return "CRITICAL"
    if hours <= lead_time_hours + safety_buffer_hours:
        return "HIGH"
    return "NORMAL"
