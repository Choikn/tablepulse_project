"""Pluggable v1 forecast provider."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Protocol

from .models import BaselineCandidate


@dataclass(frozen=True, slots=True)
class ForecastResult:
    rate: Decimal | None
    expected_consumption: Decimal | None
    expected_quantity: Decimal | None
    expected_depletion_at: datetime | None
    status: str
    method: str


class ForecastProvider(Protocol):
    def forecast(
        self,
        *,
        current_quantity: Decimal,
        recent_rate: Decimal | None,
        baseline: BaselineCandidate | None,
        as_of: datetime,
        recent_weight: Decimal,
        horizon_hours: Decimal,
    ) -> ForecastResult: ...


class WeightedBlendForecast:
    def forecast(
        self,
        *,
        current_quantity: Decimal,
        recent_rate: Decimal | None,
        baseline: BaselineCandidate | None,
        as_of: datetime,
        recent_weight: Decimal,
        horizon_hours: Decimal,
    ) -> ForecastResult:
        if recent_rate is not None and recent_rate < 0:
            raise ValueError("recent consumption rate must be non-negative")
        baseline_rate = baseline.baseline_rate if baseline is not None else None
        if recent_rate is not None and baseline_rate is not None:
            rate = recent_weight * recent_rate + (1 - recent_weight) * baseline_rate
            method = "baseline_blend"
        elif baseline_rate is not None:
            rate, method = baseline_rate, "baseline_only"
        elif recent_rate is not None:
            rate, method = recent_rate, "realtime_only"
        else:
            return ForecastResult(None, None, None, None, "INSUFFICIENT_DATA", "none")

        expected_consumption = rate * horizon_hours
        expected_quantity = current_quantity - expected_consumption
        depletion_at = None
        if rate > 0 and current_quantity > 0:
            depletion_at = as_of + timedelta(hours=float(current_quantity / rate))
        return ForecastResult(
            rate,
            expected_consumption,
            expected_quantity,
            depletion_at,
            "OK",
            method,
        )
