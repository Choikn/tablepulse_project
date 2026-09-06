from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from backend.app.decision.models import (
    BaselineCandidate,
    BaselineSource,
    DataQualityStatus,
    DecisionReference,
    RealtimeInventoryPrimitive,
)
from backend.app.decision.ports import StoreDecisionProfile
from backend.app.decision_api import DecisionApplicationService, create_decision_router
from fastapi import FastAPI


class FakeRealtime:
    def __init__(self, primitive):
        self.primitive = primitive

    def read_realtime(self, store_id, ingredient_id):
        return self.primitive if ingredient_id == self.primitive.ingredient_id else None


class FakeBaselines:
    def __init__(self, candidates=None):
        self.candidates = {
            BaselineSource.STORE: BaselineCandidate(
                BaselineSource.STORE,
                Decimal("10"),
                8,
                11,
                datetime(2026, 9, 1, tzinfo=ZoneInfo("Asia/Seoul")),
            )
        } if candidates is None else candidates

    def read_baselines(self, profile, ingredient_id, *, day_of_week, hour_of_day):
        return self.candidates


class FakeReferences:
    def read_store_profile(self, store_id):
        return StoreDecisionProfile(store_id, "AREA-1", "urban", "medium", "21_40")

    def read_reference(self, store_id, ingredient_id):
        return DecisionReference(
            Decimal("2"), Decimal("1"), Decimal("24"), Decimal("5")
        )

    def affected_menu_ids(self, ingredient_id):
        return ("MENU-002", "MENU-001", "MENU-001")


def test_store_decision_maps_core_and_provenance():
    primitive = RealtimeInventoryPrimitive(
        "STORE-1", "ING-1", Decimal("100"), Decimal("20"), None,
        datetime(2026, 9, 6, 10, tzinfo=ZoneInfo("Asia/Seoul")), 7,
        DataQualityStatus.OK,
    )
    service = DecisionApplicationService(
        FakeRealtime(primitive), FakeBaselines(), FakeReferences(), ["ING-1"],
        now=lambda: datetime(2026, 9, 6, 10, tzinfo=ZoneInfo("Asia/Seoul")),
    )
    result = service.store_inventory_risk("STORE-1")
    item = result.items[0]
    assert item.baseline_source == "STORE"
    assert item.recent_consumption_rate_1h == Decimal("20")
    assert item.freshness_status == "FRESH"
    assert [menu.menu_id for menu in item.affected_menus] == [
        "MENU-002",
        "MENU-001",
        "MENU-001",
    ]


def test_decision_router_returns_pydantic_response():
    primitive = RealtimeInventoryPrimitive(
        "STORE-1", "ING-1", Decimal("0"), None, None, None, None,
        DataQualityStatus.STALE,
    )
    service = DecisionApplicationService(
        FakeRealtime(primitive), FakeBaselines(), FakeReferences(), ["ING-1"],
        now=lambda: datetime(2026, 9, 6, 10, tzinfo=ZoneInfo("Asia/Seoul")),
    )
    app = FastAPI()
    router = create_decision_router(service)
    app.include_router(router)
    assert "/stores/{store_id}/decisions/inventory-risk" in app.openapi()["paths"]
    route = router.routes[0]
    response = route.endpoint("STORE-1")
    assert response.items[0].stockout_risk == "OUT_OF_STOCK"
    assert response.items[0].freshness_status == "STALE"


@pytest.mark.parametrize(
    ("source", "expected_forecast", "expected_freshness"),
    [
        (BaselineSource.STORE, "OK", "FRESH"),
        (BaselineSource.AREA, "OK", "FRESH"),
        (BaselineSource.COHORT, "OK", "FRESH"),
        (BaselineSource.REALTIME_ONLY, "OK", "FRESH"),
    ],
)
def test_decision_router_exposes_each_baseline_provenance(
    source, expected_forecast, expected_freshness
):
    primitive = RealtimeInventoryPrimitive(
        "STORE-1", "ING-1", Decimal("100"), Decimal("20"), None,
        datetime(2026, 9, 6, 10, tzinfo=ZoneInfo("Asia/Seoul")), 7,
        DataQualityStatus.OK,
    )
    candidates = {}
    if source is not BaselineSource.REALTIME_ONLY:
        candidates[source] = BaselineCandidate(
            source,
            Decimal("10"),
            8 if source is BaselineSource.STORE else 0,
            11,
            datetime(2026, 9, 1, tzinfo=ZoneInfo("Asia/Seoul")),
        )
    service = DecisionApplicationService(
        FakeRealtime(primitive), FakeBaselines(candidates), FakeReferences(), ["ING-1"],
        now=lambda: datetime(2026, 9, 6, 10, tzinfo=ZoneInfo("Asia/Seoul")),
    )
    app = FastAPI()
    router = create_decision_router(service)
    app.include_router(router)
    assert "/stores/{store_id}/decisions/inventory-risk" in app.openapi()["paths"]
    route = router.routes[0]
    response = route.endpoint("STORE-1")
    item = response.items[0]
    assert item.baseline_source == source.value
    assert item.forecast_status == expected_forecast
    assert item.freshness_status == expected_freshness
