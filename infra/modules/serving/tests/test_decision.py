from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from serving import decision, dynamo

NOW = datetime(2026, 9, 6, 9, 0, tzinfo=UTC)

REF = {
    "store": {"name": "테스트 매장"},
    "config": {
        "default_lead_time_hours": 24,
        "safety_buffer_hours": 6,
        "target_coverage_hours": 48,
    },
    "ingredients": {"ING-001": {"name": "닭가슴살", "lead_time_hours": 10}},
    "menus": {"MENU-002": {"name": "토마토 파스타"}},
}


def _inv(**kw):
    base = {
        "ingredient_id": "ING-001",
        "current_quantity_projection": Decimal("24800"),
        "quantity_basis": "settled",
        "unit": "g",
        "recent_consumption_quantity_1h": Decimal("3100"),
        "last_receipt_at": None,
        "settlement_version": 1,
        "settled_quantity": Decimal("24800"),
        "provisional_updated_at": "2026-09-06T08:59:00+00:00",
    }
    base.update(kw)
    return base


def test_settled_ingredient_is_absolute_and_computes_depletion() -> None:
    out = decision.compute_ingredient(_inv(), REF, NOW)
    assert out["data_quality"] == "ok"
    assert out["current_quantity"] == 24800.0
    assert out["consumption_rate_per_hour"] == 3100.0
    # 24800 / 3100 = 8h → depletion ~ 17:00
    assert out["expected_depletion_at"].startswith("2026-09-06T17:00")
    # 8h <= lead_time 10h → CRITICAL
    assert out["stockout_risk"] == "CRITICAL"
    assert "recommended_quantity" in out
    # target 3100*48 - 24800 = 148800 - 24800 = 124000
    assert out["recommended_quantity"] == 124000.0


def test_no_basis_ingredient_is_degraded_no_absolute() -> None:
    # 재고 이벤트를 아직 못 받아 basis="none" → 절대 재고 미확정
    out = decision.compute_ingredient(
        _inv(
            settlement_version=0,
            quantity_basis="none",
            current_quantity_projection=None,
        ),
        REF,
        NOW,
    )
    assert out["data_quality"] == "degraded"
    assert out["current_quantity"] is None
    assert out["expected_depletion_at"] is None
    assert out["stockout_risk"] == "NORMAL"
    assert "recommended_quantity" not in out


def test_provisional_basis_gives_absolute_from_event_stream() -> None:
    # settlement은 없지만 이벤트의 remaining_quantity로 절대 재고 확보
    out = decision.compute_ingredient(
        _inv(
            settlement_version=0,
            quantity_basis="provisional",
            current_quantity_projection=Decimal("8000"),
        ),
        REF,
        NOW,
    )
    assert out["data_quality"] == "provisional"
    assert out["current_quantity"] == 8000.0
    # 8000 / 3100 = 2.58h <= lead_time 10h → CRITICAL
    assert out["stockout_risk"] == "CRITICAL"
    assert out["expected_depletion_at"] is not None


def test_out_of_stock_when_settled_quantity_non_positive() -> None:
    out = decision.compute_ingredient(
        _inv(current_quantity_projection=Decimal("0")), REF, NOW
    )
    assert out["stockout_risk"] == "OUT_OF_STOCK"


def test_build_dashboard_sorts_and_shapes() -> None:
    parsed = {
        "inventory": [
            _inv(),
            _inv(
                ingredient_id="ING-002",
                settlement_version=0,
                quantity_basis="none",
                current_quantity_projection=None,
            ),
        ],
        "sales": {
            "today_order_count": 122,
            "today_sales_amount": 1936700,
            "recent_order_count_5m": 20,
            "provisional_updated_at": "2026-09-06T08:59:00+00:00",
        },
        "menus": [
            {
                "menu_id": "MENU-002",
                "today_quantity_sold": 40,
                "today_order_count": 33,
                "today_sales_amount": 352000,
            }
        ],
    }
    dash = decision.build_dashboard("STORE-001", parsed, REF, NOW)
    assert dash["store_name"] == "테스트 매장"
    assert dash["sales"]["today_sales_amount"] == 1936700
    assert dash["ingredients"][0]["stockout_risk"] == "CRITICAL"  # 위험 높은 순
    assert dash["menus"][0]["menu_name"] == "토마토 파스타"
    assert dash["_meta"]["ingredients_settled"] == 1
    assert dash["_meta"]["ingredients_total"] == 2


def test_gold_baseline_is_blended_and_provenance_is_exposed() -> None:
    out = decision.compute_ingredient(
        _inv(recent_consumption_quantity_1h=Decimal("100")),
        REF,
        NOW,
        {
            "baseline_rate": Decimal("300"),
            "baseline_source": "AREA",
            "baseline_updated_at": "2026-09-07T00:00:00+00:00",
            "processing_run_id": "run-1",
        },
    )
    assert out["consumption_rate_per_hour"] == 200.0
    assert out["historical_baseline_rate"] == 300.0
    assert out["baseline_source"] == "AREA"
    assert out["forecast_method"] == "baseline_blend"


def test_store_parser_keeps_only_current_gold_run() -> None:
    parsed = dynamo.parse_store_items(
        [
            {
                "dataset": {"S": "gold_serving_pointer"},
                "processing_run_id": {"S": "run-2"},
            },
            {
                "dataset": {"S": "gold_ingredient_baseline"},
                "ingredient_id": {"S": "ING-001"},
                "day_of_week": {"N": "7"},
                "hour_of_day": {"N": "18"},
                "baseline_rate": {"N": "225"},
                "baseline_source": {"S": "STORE"},
                "processing_run_id": {"S": "run-1"},
            },
            {
                "dataset": {"S": "gold_ingredient_baseline"},
                "ingredient_id": {"S": "ING-001"},
                "day_of_week": {"N": "7"},
                "hour_of_day": {"N": "18"},
                "baseline_rate": {"N": "230"},
                "baseline_source": {"S": "AREA"},
                "processing_run_id": {"S": "run-2"},
            },
        ]
    )
    assert parsed["baselines"][("ING-001", 7, 18)]["baseline_rate"] == Decimal("230")
