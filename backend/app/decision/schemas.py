"""Pydantic response models for the TRE-41 decision read API."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class AffectedMenuResponse(BaseModel):
    menu_id: str


class IngredientDecisionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    ingredient_id: str
    current_quantity: Decimal
    recent_consumption_rate_1h: Decimal | None
    expected_depletion_at: datetime | None
    stockout_risk: str
    recommended_order_at: datetime | None
    recommended_order_quantity: Decimal | None
    affected_menus: list[AffectedMenuResponse]
    forecast_status: str
    freshness_status: str
    baseline_source: str | None
    forecast_method: str
    forecast_model_version: str
    algorithm_version: str
    as_of: datetime
    realtime_updated_at: datetime | None
    baseline_updated_at: datetime | None


class StoreInventoryRiskResponse(BaseModel):
    store_id: str
    as_of: datetime
    items: list[IngredientDecisionResponse]
