from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from backend.app.gold_serving_materialization import (
    GoldServingMaterializer,
    resolved_baseline_query,
)


class FakeDynamo:
    def __init__(self) -> None:
        self.calls = []

    def batch_write_item(self, **kwargs):
        self.calls.append(kwargs)
        return {"UnprocessedItems": {}}


def _row() -> dict[str, str]:
    return {
        "store_id": "STORE-001",
        "ingredient_id": "ING-001",
        "day_of_week": "1",
        "hour_of_day": "9",
        "baseline_source": "AREA",
        "baseline_rate": "225.0000",
        "baseline_sample_days": "8",
        "baseline_observation_count": "11",
        "baseline_updated_at": "2026-09-07 00:00:00",
    }


def test_query_contains_store_area_cohort_priority_and_run_filter() -> None:
    query = resolved_baseline_query(
        database="tablepulse_dev_lake", processing_run_id="run-1"
    )
    assert "store_ingredient_consumption_baseline" in query
    assert "area_ingredient_consumption_baseline" in query
    assert "cohort_ingredient_consumption_baseline" in query
    assert "ORDER BY CASE baseline_source" in query
    assert "processing_run_id = 'run-1'" in query


def test_materializer_writes_versioned_rows_then_current_pointer() -> None:
    client = FakeDynamo()
    count = GoldServingMaterializer(
        client, table_name="tablepulse-realtime"
    ).materialize(
        [_row()],
        processing_run_id="run-1",
        gold_as_of=datetime(2026, 9, 7, tzinfo=UTC),
        daily_rows=[
            {
                "store_id": "STORE-001",
                "business_date": "2026-09-06",
                "order_count": "3",
                "sales_amount": "120.50",
                "menu_quantity_sold": "4",
            }
        ],
    )
    assert count == 2
    items = [
        request["PutRequest"]["Item"]
        for call in client.calls
        for request in call["RequestItems"]["tablepulse-realtime"]
    ]
    assert any(item["SK"]["S"].startswith("BASELINE#INGREDIENT#") for item in items)
    assert any(item["SK"]["S"] == "BATCH#SALES#2026-09-06" for item in items)
    assert any(item["SK"]["S"] == "GOLD#CURRENT" for item in items)
    assert all(item["processing_run_id"]["S"] == "run-1" for item in items)
    assert Decimal(items[0].get("baseline_rate", {"N": "0"})["N"]) >= 0
