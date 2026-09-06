"""TRE-41 Store decision read API orchestration."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException

from .decision.adapters.baseline import BaselineAdapterError
from .decision.adapters.operational import OperationalAdapterError
from .decision.adapters.realtime import RealtimeAdapterError
from .decision.models import DataQualityStatus
from .decision.ports import (
    BaselineReader,
    DecisionReferenceReader,
    RealtimePrimitiveReader,
)
from .decision.schemas import (
    AffectedMenuResponse,
    IngredientDecisionResponse,
    StoreInventoryRiskResponse,
)
from .decision.service import DecisionService


class DecisionApplicationService:
    """Compose TRE-40 readers with the existing TRE-39 DecisionService."""

    def __init__(
        self,
        realtime: RealtimePrimitiveReader,
        baselines: BaselineReader,
        references: DecisionReferenceReader,
        ingredients: Sequence[str],
        *,
        decision_service: DecisionService | None = None,
        now: Callable[[], datetime] | None = None,
        timezone: ZoneInfo | None = None,
    ) -> None:
        self._realtime = realtime
        self._baselines = baselines
        self._references = references
        self._ingredients = tuple(sorted(set(ingredients)))
        self._decision = decision_service or DecisionService()
        self._timezone = timezone or ZoneInfo("Asia/Seoul")
        self._now = now or (lambda: datetime.now(self._timezone))

    def store_inventory_risk(self, store_id: str) -> StoreInventoryRiskResponse:
        as_of = self._now()
        if as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("decision clock must be timezone-aware")
        profile = self._references.read_store_profile(store_id)
        local_as_of = as_of.astimezone(self._timezone)
        items: list[IngredientDecisionResponse] = []
        for ingredient_id in self._ingredients:
            primitive = self._realtime.read_realtime(store_id, ingredient_id)
            if primitive is None:
                continue
            candidates = self._baselines.read_baselines(
                profile,
                ingredient_id,
                day_of_week=local_as_of.isoweekday(),
                hour_of_day=local_as_of.hour,
            )
            reference = self._references.read_reference(store_id, ingredient_id)
            result = self._decision.decide(
                primitive,
                candidates,
                reference,
                as_of=as_of,
            )
            items.append(
                IngredientDecisionResponse(
                    ingredient_id=ingredient_id,
                    current_quantity=result.current_quantity,
                    recent_consumption_rate_1h=result.recent_consumption_rate_per_hour,
                    expected_depletion_at=result.expected_depletion_at,
                    stockout_risk=result.stockout_risk,
                    recommended_order_at=result.recommended_order_at,
                    recommended_order_quantity=result.recommended_order_quantity,
                    affected_menus=[
                        AffectedMenuResponse(menu_id=menu_id)
                        for menu_id in self._references.affected_menu_ids(ingredient_id)
                    ],
                    forecast_status=result.forecast_status,
                    freshness_status=_freshness_status(
                        primitive.data_quality_status, result.forecast_status
                    ),
                    baseline_source=(
                        result.baseline_source.value
                        if result.baseline_source is not None
                        else None
                    ),
                    forecast_method=result.forecast_method,
                    forecast_model_version=result.forecast_model_version,
                    algorithm_version=result.algorithm_version,
                    as_of=result.as_of,
                    realtime_updated_at=primitive.provisional_updated_at,
                    baseline_updated_at=(
                        candidates[result.baseline_source].baseline_updated_at
                        if result.baseline_source in candidates
                        else None
                    ),
                )
            )
        return StoreInventoryRiskResponse(store_id=store_id, as_of=as_of, items=items)


def create_decision_router(service: DecisionApplicationService) -> APIRouter:
    router = APIRouter(tags=["decisions"])

    @router.get(
        "/stores/{store_id}/decisions/inventory-risk",
        response_model=StoreInventoryRiskResponse,
        summary="Read ingredient stockout risk and reorder decisions for a Store",
    )
    def inventory_risk(store_id: str) -> StoreInventoryRiskResponse:
        try:
            return service.store_inventory_risk(store_id)
        except OperationalAdapterError as error:
            if str(error).startswith("store profile not found"):
                raise HTTPException(status_code=404, detail=str(error)) from error
            raise HTTPException(
                status_code=502, detail="operational reference unavailable"
            ) from error
        except (RealtimeAdapterError, BaselineAdapterError) as error:
            raise HTTPException(status_code=502, detail=str(error)) from error

    return router


def _freshness_status(quality: DataQualityStatus, forecast_status: str) -> str:
    if forecast_status == "INSUFFICIENT_DATA":
        return "INSUFFICIENT_DATA"
    # Store-facing contract collapses invalid and unknown source quality into
    # STALE while preserving the core's explicit insufficient-data status.
    return {
        DataQualityStatus.OK: "FRESH",
        DataQualityStatus.DEGRADED: "DEGRADED",
        DataQualityStatus.STALE: "STALE",
        DataQualityStatus.INVALID: "STALE",
        DataQualityStatus.UNKNOWN: "STALE",
    }[quality]
