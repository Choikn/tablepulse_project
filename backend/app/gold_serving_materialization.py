"""Materialize the published Gold view into the existing realtime table.

Gold remains authoritative in S3/Athena.  These rows are a versioned serving
cache for the dashboard; the pointer row is published last so an incomplete
run is never selected by readers.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any

from boto3.dynamodb.types import TypeSerializer


def resolved_baseline_query(*, database: str, processing_run_id: str) -> str:
    """Return one Store-resolved row per ingredient/time grain.

    The priority is the same as TRE-39: STORE, then AREA, then COHORT.  The
    query intentionally resolves the fallback at materialization time so the
    dashboard only needs DynamoDB point reads.
    """
    db = database.replace("`", "")
    run = processing_run_id.replace("'", "''")

    def candidate(dataset: str) -> str:
        safe = "".join(ch if ch.isalnum() else "_" for ch in processing_run_id)
        return f"{dataset}__candidate__{safe}"

    specs = (
        (
            "STORE",
            candidate("store_ingredient_consumption_baseline"),
            "s.store_id = b.store_id",
        ),
        (
            "AREA",
            candidate("area_ingredient_consumption_baseline"),
            "s.area_id = b.area_id",
        ),
        (
            "COHORT",
            candidate("cohort_ingredient_consumption_baseline"),
            "s.store_size = b.store_size_bucket AND "
            "(CASE WHEN s.seat_count <= 20 THEN '00_20' "
            "WHEN s.seat_count <= 40 THEN '21_40' "
            "WHEN s.seat_count <= 60 THEN '41_60' ELSE '61_plus' END) "
            "= b.seat_count_bucket AND a.commercial_type = b.commercial_type",
        ),
    )
    branches = []
    for source, dataset, join in specs:
        keys = (
            "s.store_id, b.ingredient_id, b.day_of_week, b.hour_of_day, "
            f"'{source}' AS baseline_source, b.baseline_rate, "
            "b.baseline_sample_days, b.baseline_observation_count, "
            "b.baseline_updated_at, b.processing_run_id"
        )
        if source == "COHORT":
            from_clause = (
                f"FROM {db}.{dataset} b "
                f"JOIN {db}.tre45_reference_store s "
                "ON s.store_size = b.store_size_bucket "
                "AND (CASE WHEN s.seat_count <= 20 THEN '00_20' "
                "WHEN s.seat_count <= 40 THEN '21_40' "
                "WHEN s.seat_count <= 60 THEN '41_60' ELSE '61_plus' END) "
                "= b.seat_count_bucket "
                f"JOIN {db}.tre45_reference_area a ON a.area_id = s.area_id "
                "AND a.commercial_type = b.commercial_type"
            )
        else:
            from_clause = (
                f"FROM {db}.{dataset} b JOIN {db}.tre45_reference_store s ON {join}"
            )
        branches.append(f"SELECT {keys} {from_clause} WHERE s.is_active = true")
    union = " UNION ALL ".join(branches)
    return f"""WITH candidates AS ({union}), ranked AS (
  SELECT *, row_number() OVER (
    PARTITION BY store_id, ingredient_id, day_of_week, hour_of_day
    ORDER BY CASE baseline_source WHEN 'STORE' THEN 1 WHEN 'AREA' THEN 2 ELSE 3 END
  ) AS priority_rank
  FROM candidates
  WHERE processing_run_id = '{run}'
)
SELECT store_id, ingredient_id, day_of_week, hour_of_day, baseline_source,
       baseline_rate, baseline_sample_days, baseline_observation_count,
       baseline_updated_at, processing_run_id
FROM ranked
WHERE priority_rank = 1"""


def daily_sales_query(*, database: str, processing_run_id: str) -> str:
    db = database.replace("`", "")
    run = processing_run_id.replace("'", "''")
    safe = "".join(ch if ch.isalnum() else "_" for ch in processing_run_id)
    return f"""SELECT business_date, store_id, order_count, sales_amount,
       menu_quantity_sold, processing_run_id
FROM {db}.hq_store_daily_performance__candidate__{safe}
WHERE processing_run_id = '{run}'"""


class GoldServingMaterializer:
    """Write versioned rows and publish the DynamoDB serving pointer last."""

    def __init__(self, client: Any, *, table_name: str) -> None:
        self._client = client
        self._table_name = table_name
        self._serializer = TypeSerializer()

    def materialize(
        self,
        rows: list[dict[str, str | None]],
        *,
        processing_run_id: str,
        gold_as_of: datetime,
        daily_rows: list[dict[str, str | None]] | None = None,
    ) -> int:
        requests = [
            self._put_baseline(row, processing_run_id, gold_as_of) for row in rows
        ]
        requests.extend(
            self._put_daily(row, processing_run_id, gold_as_of)
            for row in daily_rows or []
        )
        self._batch_write(requests)
        stores = sorted({str(row["store_id"]) for row in rows if row.get("store_id")})
        pointer_requests = [
            {
                "PutRequest": {
                    "Item": self._item(
                        {
                            "PK": f"STORE#{store_id}",
                            "SK": "GOLD#CURRENT",
                            "dataset": "gold_serving_pointer",
                            "processing_run_id": processing_run_id,
                            "gold_as_of": gold_as_of.isoformat(),
                            "updated_at": datetime.now().astimezone().isoformat(),
                        }
                    )
                }
            }
            for store_id in stores
        ]
        self._batch_write(pointer_requests)
        return len(requests)

    def _put_baseline(
        self, row: dict[str, str | None], run_id: str, as_of: datetime
    ) -> dict[str, Any]:
        store = str(row["store_id"])
        ingredient = str(row["ingredient_id"])
        dow = str(row["day_of_week"])
        hour = str(row["hour_of_day"])
        values = {
            "PK": f"STORE#{store}",
            "SK": f"BASELINE#INGREDIENT#{ingredient}#DOW#{dow}#HOUR#{hour}",
            "dataset": "gold_ingredient_baseline",
            "ingredient_id": ingredient,
            "baseline_source": str(row["baseline_source"]),
            "baseline_rate": Decimal(str(row["baseline_rate"])),
            "baseline_sample_days": int(str(row["baseline_sample_days"])),
            "baseline_observation_count": int(str(row["baseline_observation_count"])),
            "baseline_updated_at": row.get("baseline_updated_at"),
            "processing_run_id": run_id,
            "gold_as_of": as_of.isoformat(),
            "day_of_week": int(dow),
            "hour_of_day": int(hour),
        }
        return {"PutRequest": {"Item": self._item(values)}}

    def _put_daily(
        self, row: dict[str, str | None], run_id: str, as_of: datetime
    ) -> dict[str, Any]:
        store = str(row["store_id"])
        date = str(row["business_date"])
        values = {
            "PK": f"STORE#{store}",
            "SK": f"BATCH#SALES#{date}",
            "dataset": "batch_store_daily_performance",
            "business_date": date,
            "order_count": int(str(row["order_count"])),
            "sales_amount": Decimal(str(row["sales_amount"])),
            "menu_quantity_sold": int(str(row["menu_quantity_sold"])),
            "processing_run_id": run_id,
            "gold_as_of": as_of.isoformat(),
        }
        return {"PutRequest": {"Item": self._item(values)}}

    def _item(self, values: dict[str, object]) -> dict[str, dict[str, str]]:
        return {
            key: self._serializer.serialize(value)
            for key, value in values.items()
            if value is not None
        }

    def _batch_write(self, requests: list[dict[str, Any]]) -> None:
        for start in range(0, len(requests), 25):
            pending = requests[start : start + 25]
            while pending:
                response = self._client.batch_write_item(
                    RequestItems={self._table_name: pending}
                )
                pending = response.get("UnprocessedItems", {}).get(self._table_name, [])
