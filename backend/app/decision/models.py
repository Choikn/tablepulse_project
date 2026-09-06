"""Immutable input and output models for TRE-39 decision calculations."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum


class BaselineSource(StrEnum):
    STORE = "STORE"
    AREA = "AREA"
    COHORT = "COHORT"
    REALTIME_ONLY = "REALTIME_ONLY"


class DataQualityStatus(StrEnum):
    OK = "OK"
    DEGRADED = "DEGRADED"
    STALE = "STALE"
    INVALID = "INVALID"
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True, slots=True)
class RealtimeInventoryPrimitive:
    store_id: str
    ingredient_id: str
    current_quantity_projection: Decimal
    recent_consumption_rate_per_hour: Decimal | None
    last_receipt_at: datetime | None
    provisional_updated_at: datetime | None
    last_applied_sequence: int | None
    data_quality_status: DataQualityStatus


@dataclass(frozen=True, slots=True)
class BaselineCandidate:
    baseline_source: BaselineSource
    baseline_rate: Decimal
    baseline_sample_days: int
    baseline_observation_count: int
    baseline_updated_at: datetime | None

    def __post_init__(self) -> None:
        if self.baseline_rate < 0:
            raise ValueError("baseline_rate must be non-negative")
        if self.baseline_sample_days < 0 or self.baseline_observation_count < 0:
            raise ValueError("baseline metadata must be non-negative")


@dataclass(frozen=True, slots=True)
class DecisionReference:
    lead_time_hours: Decimal
    safety_buffer_hours: Decimal
    target_coverage_hours: Decimal
    outstanding_incoming_quantity: Decimal

    def __post_init__(self) -> None:
        if (
            self.lead_time_hours < 0
            or self.safety_buffer_hours < 0
            or self.target_coverage_hours < 0
            or self.outstanding_incoming_quantity < 0
        ):
            raise ValueError("decision reference values must be non-negative")


@dataclass(frozen=True, slots=True)
class DecisionConfig:
    min_store_history_days: int = 7
    min_store_observations: int = 10
    min_fallback_observations: int = 10
    recent_weight: Decimal = Decimal("0.5")
    forecast_horizon_hours: Decimal = Decimal("24")
    algorithm_version: str = "v1"
    forecast_model_version: str = "rules-v1"

    def __post_init__(self) -> None:
        if not 0 <= self.recent_weight <= 1:
            raise ValueError("recent_weight must be between 0 and 1")
        if self.forecast_horizon_hours < 0:
            raise ValueError("forecast_horizon_hours must be non-negative")
        if (
            self.min_store_history_days < 0
            or self.min_store_observations < 0
            or self.min_fallback_observations < 0
        ):
            raise ValueError("minimum history thresholds must be non-negative")


@dataclass(frozen=True, slots=True)
class DecisionResult:
    store_id: str
    ingredient_id: str
    as_of: datetime
    current_quantity: Decimal
    recent_consumption_rate_per_hour: Decimal | None
    baseline_rate: Decimal | None
    baseline_source: BaselineSource | None
    forecast_consumption_rate: Decimal | None
    expected_consumption: Decimal | None
    expected_quantity: Decimal | None
    expected_depletion_at: datetime | None
    stockout_risk: str
    recommended_order_at: datetime | None
    recommended_order_quantity: Decimal | None
    forecast_status: str
    forecast_method: str
    forecast_model_version: str
    algorithm_version: str
