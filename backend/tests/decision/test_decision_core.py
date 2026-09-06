from datetime import UTC, datetime
from decimal import Decimal

import pytest
from backend.app.decision.baseline_resolver import resolve_baseline
from backend.app.decision.models import (
    BaselineCandidate,
    BaselineSource,
    DataQualityStatus,
    DecisionConfig,
    DecisionReference,
    RealtimeInventoryPrimitive,
)
from backend.app.decision.risk import assess_risk
from backend.app.decision.service import DecisionService

AS_OF = datetime(2026, 9, 6, 12, tzinfo=UTC)


def candidate(source: BaselineSource, *, days=10, observations=20, rate="10"):
    return BaselineCandidate(
        source, Decimal(rate), days, observations, AS_OF
    )


def config() -> DecisionConfig:
    return DecisionConfig(
        min_store_history_days=7,
        min_store_observations=10,
        min_fallback_observations=5,
        recent_weight=Decimal("0.25"),
        forecast_horizon_hours=Decimal("2"),
    )


def primitive(*, current="100", recent="20", quality=DataQualityStatus.OK):
    return RealtimeInventoryPrimitive(
        "store-1",
        "ingredient-1",
        Decimal(current),
        Decimal(recent) if recent is not None else None,
        None,
        AS_OF,
        3,
        quality,
    )


def reference(incoming="0") -> DecisionReference:
    return DecisionReference(
        Decimal("4"), Decimal("2"), Decimal("10"), Decimal(incoming)
    )


def test_resolver_uses_store_area_cohort_priority_and_realtime_fallback() -> None:
    assert resolve_baseline(
        {BaselineSource.STORE: candidate(BaselineSource.STORE)}, config()
    ).baseline_source is BaselineSource.STORE
    assert resolve_baseline(
        {
            BaselineSource.STORE: candidate(BaselineSource.STORE, days=2),
            BaselineSource.AREA: candidate(BaselineSource.AREA),
        }, config()
    ).baseline_source is BaselineSource.AREA
    assert resolve_baseline(
        {
            BaselineSource.STORE: candidate(BaselineSource.STORE, days=2),
            BaselineSource.AREA: candidate(BaselineSource.AREA, observations=1),
            BaselineSource.COHORT: candidate(BaselineSource.COHORT),
        }, config()
    ).baseline_source is BaselineSource.COHORT
    assert resolve_baseline({}, config()) is None


def test_service_blends_forecast_and_accounts_for_incoming_inventory() -> None:
    result = DecisionService(config()).decide(
        primitive(),
        {BaselineSource.STORE: candidate(BaselineSource.STORE, rate="40")},
        reference(incoming="300"),
        as_of=AS_OF,
    )
    assert result.baseline_source is BaselineSource.STORE
    assert result.forecast_consumption_rate == Decimal("35")
    assert result.expected_consumption == Decimal("70")
    assert result.expected_quantity == Decimal("30")
    assert result.recommended_order_quantity == Decimal("0")
    assert result.forecast_status == "OK"


def test_service_realtime_only_and_insufficient_data() -> None:
    result = DecisionService(config()).decide(
        primitive(recent="8"), {}, reference(), as_of=AS_OF
    )
    assert result.baseline_source is BaselineSource.REALTIME_ONLY
    assert result.forecast_consumption_rate == Decimal("8")
    assert result.forecast_method == "realtime_only"

    result = DecisionService(config()).decide(
        primitive(recent=None), {}, reference(), as_of=AS_OF
    )
    assert result.forecast_status == "INSUFFICIENT_DATA"
    assert result.stockout_risk == "UNKNOWN"
    assert result.recommended_order_quantity is None

    baseline_result = DecisionService(config()).decide(
        primitive(recent=None),
        {BaselineSource.STORE: candidate(BaselineSource.STORE, rate="12")},
        reference(),
        as_of=AS_OF,
    )
    assert baseline_result.forecast_consumption_rate == Decimal("12")
    assert baseline_result.forecast_method == "baseline_only"


def test_zero_rate_has_no_depletion_time() -> None:
    result = DecisionService(config()).decide(
        primitive(recent="0"), {}, reference(), as_of=AS_OF
    )
    assert result.forecast_consumption_rate == Decimal("0")
    assert result.expected_depletion_at is None
    assert result.stockout_risk == "NORMAL"


def test_unusable_realtime_quality_falls_back_to_baseline_or_insufficient() -> None:
    stale = primitive(quality=DataQualityStatus.STALE)
    with_baseline = DecisionService(config()).decide(
        stale,
        {BaselineSource.STORE: candidate(BaselineSource.STORE, rate="12")},
        reference(),
        as_of=AS_OF,
    )
    assert with_baseline.forecast_method == "baseline_only"
    assert with_baseline.forecast_consumption_rate == Decimal("12")

    without_baseline = DecisionService(config()).decide(
        stale, {}, reference(), as_of=AS_OF
    )
    assert without_baseline.baseline_source is None
    assert without_baseline.forecast_status == "INSUFFICIENT_DATA"
    assert without_baseline.stockout_risk == "UNKNOWN"


@pytest.mark.parametrize(
    ("hours", "expected"),
    [("4", "CRITICAL"), ("6", "HIGH"), ("6.01", "NORMAL")],
)
def test_risk_thresholds(hours: str, expected: str) -> None:
    assert (
        assess_risk(
            current_quantity=Decimal(hours),
            forecast_rate=Decimal("1"),
            lead_time_hours=Decimal("4"),
            safety_buffer_hours=Decimal("2"),
        )
        == expected
    )


def test_zero_and_negative_quantity_are_out_of_stock() -> None:
    for quantity in ("0", "-1"):
        result = DecisionService(config()).decide(
            primitive(current=quantity),
            {BaselineSource.STORE: candidate(BaselineSource.STORE)},
            reference(),
            as_of=AS_OF,
        )
        assert result.stockout_risk == "OUT_OF_STOCK"


def test_invalid_weights_and_negative_rates_are_rejected() -> None:
    with pytest.raises(ValueError):
        DecisionConfig(recent_weight=Decimal("1.1"))
    with pytest.raises(ValueError):
        candidate(BaselineSource.STORE, rate="-1")
    with pytest.raises(ValueError):
        DecisionService(config()).decide(
            primitive(recent="-1"), {}, reference(), as_of=AS_OF
        )


def test_as_of_must_be_timezone_aware() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        DecisionService(config()).decide(
            primitive(), {}, reference(), as_of=datetime(2026, 9, 6, 12)
        )
