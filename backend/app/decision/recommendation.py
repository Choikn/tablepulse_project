"""Deterministic reorder recommendation rules."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal


@dataclass(frozen=True, slots=True)
class RecommendationResult:
    order_at: datetime | None
    quantity: Decimal | None


def recommend_order(
    *,
    current_quantity: Decimal,
    forecast_rate: Decimal | None,
    expected_depletion_at: datetime | None,
    lead_time_hours: Decimal,
    safety_buffer_hours: Decimal,
    target_coverage_hours: Decimal,
    outstanding_incoming_quantity: Decimal,
) -> RecommendationResult:
    if forecast_rate is None:
        return RecommendationResult(None, None)
    target_quantity = forecast_rate * target_coverage_hours
    quantity = max(
        Decimal("0"),
        target_quantity - current_quantity - outstanding_incoming_quantity,
    )
    order_at = None
    if expected_depletion_at is not None:
        order_at = expected_depletion_at - timedelta(
            hours=float(lead_time_hours + safety_buffer_hours)
        )
    return RecommendationResult(order_at, quantity)
