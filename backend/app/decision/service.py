"""Orchestration for the pure TRE-39 decision core."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

from .baseline_resolver import resolve_baseline
from .forecast import ForecastProvider, WeightedBlendForecast
from .models import (
    BaselineCandidate,
    BaselineSource,
    DataQualityStatus,
    DecisionConfig,
    DecisionReference,
    DecisionResult,
    RealtimeInventoryPrimitive,
)
from .recommendation import recommend_order
from .risk import assess_risk


class DecisionService:
    def __init__(
        self,
        config: DecisionConfig | None = None,
        forecast_provider: ForecastProvider | None = None,
    ) -> None:
        self.config = config or DecisionConfig()
        self.forecast_provider = forecast_provider or WeightedBlendForecast()

    def decide(
        self,
        primitive: RealtimeInventoryPrimitive,
        candidates: Mapping[BaselineSource, BaselineCandidate],
        reference: DecisionReference,
        *,
        as_of: datetime,
    ) -> DecisionResult:
        if as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("as_of must be timezone-aware")
        baseline = resolve_baseline(candidates, self.config)
        effective_recent_rate = (
            primitive.recent_consumption_rate_per_hour
            if primitive.data_quality_status is DataQualityStatus.OK
            else None
        )
        forecast = self.forecast_provider.forecast(
            current_quantity=primitive.current_quantity_projection,
            recent_rate=effective_recent_rate,
            baseline=baseline,
            as_of=as_of,
            recent_weight=self.config.recent_weight,
            horizon_hours=self.config.forecast_horizon_hours,
        )
        risk = assess_risk(
            current_quantity=primitive.current_quantity_projection,
            forecast_rate=forecast.rate,
            lead_time_hours=reference.lead_time_hours,
            safety_buffer_hours=reference.safety_buffer_hours,
        )
        recommendation = recommend_order(
            current_quantity=primitive.current_quantity_projection,
            forecast_rate=forecast.rate,
            expected_depletion_at=forecast.expected_depletion_at,
            lead_time_hours=reference.lead_time_hours,
            safety_buffer_hours=reference.safety_buffer_hours,
            target_coverage_hours=reference.target_coverage_hours,
            outstanding_incoming_quantity=reference.outstanding_incoming_quantity,
        )
        return DecisionResult(
            primitive.store_id,
            primitive.ingredient_id,
            as_of,
            primitive.current_quantity_projection,
            primitive.recent_consumption_rate_per_hour,
            baseline.baseline_rate if baseline else None,
            (
                baseline.baseline_source
                if baseline
                else (
                    BaselineSource.REALTIME_ONLY
                    if effective_recent_rate is not None
                    else None
                )
            ),
            forecast.rate,
            forecast.expected_consumption,
            forecast.expected_quantity,
            forecast.expected_depletion_at,
            risk,
            recommendation.order_at,
            recommendation.quantity,
            forecast.status,
            forecast.method,
            self.config.forecast_model_version,
            self.config.algorithm_version,
        )
