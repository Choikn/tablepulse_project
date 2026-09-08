"""Reusable Athena SQL for TRE-45 smoke and TRE-31 periodic Gold runs."""

from __future__ import annotations

import re
from dataclasses import dataclass

_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Reconciliation demo identities are synthetic and do not have a PostgreSQL
# reference snapshot row. They remain in Bronze/Silver for recovery demos, but
# must not become Periodic Gold input.
_PERIODIC_DEMO_EXCLUSION = "AND (run_id IS NULL OR run_id NOT LIKE 'recon-demo-%')"

SEAT_COUNT_BUCKET_SQL = """CASE
    WHEN r.seat_count <= 20 THEN '00_20'
    WHEN r.seat_count <= 40 THEN '21_40'
    WHEN r.seat_count <= 60 THEN '41_60'
    ELSE '61_plus'
END"""


def seat_count_bucket(seat_count: int) -> str:
    """Python equivalent of the validated TRE-31 cohort SQL transform."""
    if seat_count <= 20:
        return "00_20"
    if seat_count <= 40:
        return "21_40"
    if seat_count <= 60:
        return "41_60"
    return "61_plus"


@dataclass(frozen=True, slots=True)
class BaselineSpec:
    dataset: str
    domain: str
    level: str


BASELINE_SPECS = (
    BaselineSpec("store_ingredient_consumption_baseline", "ingredient", "store"),
    BaselineSpec("area_ingredient_consumption_baseline", "ingredient", "area"),
    BaselineSpec("cohort_ingredient_consumption_baseline", "ingredient", "cohort"),
    BaselineSpec("store_menu_sales_baseline", "menu", "store"),
    BaselineSpec("area_menu_sales_baseline", "menu", "area"),
    BaselineSpec("cohort_menu_sales_baseline", "menu", "cohort"),
)


def build_hq_store_daily_ctas(
    *,
    database: str,
    processing_run_id: str,
    output_location: str,
    as_of: str,
    history_window_days: int = 84,
    output_table: str = "hq_store_daily_performance",
) -> str:
    """Build the minimal HQ daily analytical candidate from canonical Silver."""
    database_name = _identifier(database, "database")
    table = _table_name(database_name, _identifier(output_table, "dataset"))
    start = _sql_literal(_window_start(as_of, history_window_days))
    end = _sql_literal(as_of)
    run_id = _sql_literal(processing_run_id)
    return f"""CREATE TABLE {table}
WITH (
  format = 'PARQUET',
  external_location = '{output_location}',
  write_compression = 'SNAPPY'
) AS
WITH orders AS (
  SELECT date(occurred_at AT TIME ZONE 'Asia/Seoul') AS business_date,
         store_id, count(DISTINCT order_id) AS order_count,
         sum(total_amount) AS sales_amount
  FROM {_table_name(database_name, 'fact_order')}
  WHERE occurred_at >= from_iso8601_timestamp('{start}')
    AND occurred_at < from_iso8601_timestamp('{end}')
    {_PERIODIC_DEMO_EXCLUSION}
  GROUP BY 1, 2
), items AS (
  SELECT date(occurred_at AT TIME ZONE 'Asia/Seoul') AS business_date,
         store_id, sum(quantity) AS menu_quantity_sold
  FROM {_table_name(database_name, 'fact_order_item')}
  WHERE occurred_at >= from_iso8601_timestamp('{start}')
    AND occurred_at < from_iso8601_timestamp('{end}')
    {_PERIODIC_DEMO_EXCLUSION}
  GROUP BY 1, 2
)
SELECT o.business_date, o.store_id, o.order_count,
       CAST(o.sales_amount AS decimal(18,2)) AS sales_amount,
       CAST(coalesce(i.menu_quantity_sold, 0) AS bigint) AS menu_quantity_sold,
       '{run_id}' AS processing_run_id
FROM orders o LEFT JOIN items i
  ON i.business_date = o.business_date AND i.store_id = o.store_id"""


def reference_table_queries(
    *, database: str, bucket: str, snapshot_id: str
) -> list[str]:
    database_name = _identifier(database, "database")
    store_table = _table_name(database_name, "tre45_reference_store")
    area_table = _table_name(database_name, "tre45_reference_area")
    root = f"s3://{bucket}/reference/snapshot_id={snapshot_id}"
    return [
        f"DROP TABLE IF EXISTS {store_table}",
        f"""CREATE EXTERNAL TABLE {store_table} (
  store_id string,
  name string,
  area_id string,
  store_size string,
  seat_count int,
  opened_at string,
  is_active boolean
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION '{root}/store/'""",
        f"DROP TABLE IF EXISTS {area_table}",
        f"""CREATE EXTERNAL TABLE {area_table} (
  area_id string,
  region string,
  district string,
  commercial_type string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION '{root}/area/'""",
    ]


def build_baseline_ctas(
    spec: BaselineSpec,
    *,
    database: str,
    historical_run_id: str | None = None,
    processing_run_id: str,
    output_location: str,
    as_of: str | None = None,
    history_window_days: int = 84,
    output_table: str | None = None,
) -> str:
    if (as_of is None) == (historical_run_id is None):
        raise ValueError("provide exactly one of historical_run_id or as_of")
    if history_window_days <= 0:
        raise ValueError("history_window_days must be positive")
    database_name = _identifier(database, "database")
    source = _source_ctes(
        spec.domain,
        database,
        historical_run_id=historical_run_id,
        as_of=as_of,
        history_window_days=history_window_days,
    )
    bounds = (
        _periodic_bounds(as_of, history_window_days)
        if as_of is not None
        else """bounds AS (
  SELECT min(business_date) AS min_date, max(business_date) AS max_date
  FROM scoped
)"""
    )
    select_keys, group_keys = _level_projection(spec.level, spec.domain)
    output_table_name = _table_name(
        database_name, _identifier(output_table or spec.dataset, "dataset")
    )
    return f"""CREATE TABLE {output_table_name}
WITH (
  format = 'PARQUET',
  external_location = '{output_location}',
  write_compression = 'SNAPPY'
) AS
WITH
{source},
{bounds},
calendar AS (
  SELECT d AS business_date
  FROM bounds
  CROSS JOIN UNNEST(sequence(min_date, max_date, interval '1' day)) AS t(d)
),
hours AS (
  SELECT h AS hour_of_day
  FROM UNNEST(sequence(0, 23)) AS t(h)
),
entities AS (
  SELECT DISTINCT store_id, entity_id
  FROM scoped
),
observed AS (
  SELECT
    store_id,
    entity_id,
    business_date,
    hour_of_day,
    sum(quantity) AS hourly_quantity,
    count(*) AS observation_count
  FROM scoped
  GROUP BY 1,2,3,4
),
framed AS (
  SELECT
    e.store_id,
    e.entity_id,
    c.business_date,
    day_of_week(c.business_date) AS day_of_week,
    h.hour_of_day,
    coalesce(o.hourly_quantity, CAST(0 AS decimal(18,4))) AS hourly_quantity,
    coalesce(o.observation_count, 0) AS observation_count
  FROM entities e
  CROSS JOIN calendar c
  CROSS JOIN hours h
  LEFT JOIN observed o
    ON o.store_id = e.store_id
   AND o.entity_id = e.entity_id
   AND o.business_date = c.business_date
   AND o.hour_of_day = h.hour_of_day
),
enriched AS (
  SELECT
    f.*,
    r.area_id,
    r.store_size AS store_size_bucket,
    {SEAT_COUNT_BUCKET_SQL} AS seat_count_bucket,
    a.commercial_type
  FROM framed f
    JOIN {_table_name(database_name, "tre45_reference_store")} r
      ON r.store_id = f.store_id
    JOIN {_table_name(database_name, "tre45_reference_area")} a
      ON a.area_id = r.area_id
  WHERE r.is_active = true
    AND f.business_date >= CAST(r.opened_at AS date)
)
SELECT
  {select_keys},
  CAST(avg(hourly_quantity) AS decimal(18,4)) AS baseline_rate,
  CAST(count(DISTINCT business_date) AS bigint) AS baseline_sample_days,
  CAST(sum(observation_count) AS bigint) AS baseline_observation_count,
  CAST(current_timestamp AS timestamp) AS baseline_updated_at,
  '{_sql_literal(processing_run_id)}' AS processing_run_id
FROM enriched
GROUP BY {group_keys}
HAVING sum(observation_count) > 0"""


def validation_queries(
    spec: BaselineSpec, *, database: str, table_name: str | None = None
) -> list[tuple[str, str]]:
    database_name = _identifier(database, "database")
    table = _table_name(
        database_name, _identifier(table_name or spec.dataset, "dataset")
    )
    select_keys = _output_select_keys(spec.level, spec.domain)
    group_keys = _output_group_keys(spec.level, spec.domain)
    duplicate_query = (
        f"SELECT count(*) AS duplicate_groups FROM "
        f"(SELECT {select_keys}, count(*) c FROM {table} "
        f"GROUP BY {group_keys} HAVING count(*) > 1)"
    )
    return [
        (
            f"{spec.dataset}:invalid_metrics",
            f"SELECT count(*) AS invalid_rows FROM {table} "
            "WHERE baseline_rate < 0 OR baseline_sample_days <= 0 "
            "OR baseline_observation_count <= 0 OR processing_run_id IS NULL",
        ),
        (f"{spec.dataset}:duplicate_grain", duplicate_query),
        (f"{spec.dataset}:row_count", f"SELECT count(*) AS row_count FROM {table}"),
    ]


def hq_validation_queries(
    *, database: str, table_name: str = "hq_store_daily_performance"
) -> list[tuple[str, str]]:
    table = _table_name(
        _identifier(database, "database"), _identifier(table_name, "dataset")
    )
    return [
        (
            "hq_store_daily_performance:invalid_metrics",
            f"SELECT count(*) FROM {table} WHERE order_count < 0 "
            "OR sales_amount < 0 OR menu_quantity_sold < 0 "
            "OR processing_run_id IS NULL",
        ),
        (
            "hq_store_daily_performance:duplicate_grain",
            f"SELECT count(*) FROM (SELECT business_date, store_id, count(*) c "
            f"FROM {table} GROUP BY 1, 2 HAVING count(*) > 1)",
        ),
        ("hq_store_daily_performance:row_count", f"SELECT count(*) FROM {table}"),
    ]


def reference_coverage_query(*, database: str, historical_run_id: str) -> str:
    database_name = _identifier(database, "database")
    run_id = _sql_literal(historical_run_id)
    return f"""SELECT count(*) AS unresolved_store_count
FROM (
  SELECT DISTINCT store_id
  FROM {_table_name(database_name, "fact_inventory_movement")}
  WHERE source = 'historical-generator' AND run_id = '{run_id}'
  UNION
  SELECT DISTINCT store_id
  FROM {_table_name(database_name, "fact_order_item")}
  WHERE source = 'historical-generator' AND run_id = '{run_id}'
) f
LEFT JOIN {_table_name(database_name, "tre45_reference_store")} r
  ON r.store_id = f.store_id
LEFT JOIN {_table_name(database_name, "tre45_reference_area")} a
  ON a.area_id = r.area_id
WHERE r.store_id IS NULL OR a.area_id IS NULL"""


def periodic_reference_coverage_query(
    *, database: str, as_of: str, history_window_days: int = 84
) -> str:
    database_name = _identifier(database, "database")
    start = _sql_literal(_window_start(as_of, history_window_days))
    end = _sql_literal(as_of)
    return f"""SELECT count(*) AS unresolved_store_count
FROM (
  SELECT DISTINCT store_id FROM {_table_name(database_name, "fact_inventory_movement")}
  WHERE occurred_at >= from_iso8601_timestamp('{start}')
    AND occurred_at < from_iso8601_timestamp('{end}')
    {_PERIODIC_DEMO_EXCLUSION}
  UNION
  SELECT DISTINCT store_id FROM {_table_name(database_name, "fact_order_item")}
  WHERE occurred_at >= from_iso8601_timestamp('{start}')
    AND occurred_at < from_iso8601_timestamp('{end}')
    {_PERIODIC_DEMO_EXCLUSION}
) f
LEFT JOIN {_table_name(database_name, "tre45_reference_store")} r
  ON r.store_id = f.store_id
LEFT JOIN {_table_name(database_name, "tre45_reference_area")} a
  ON a.area_id = r.area_id
    WHERE r.store_id IS NULL OR a.area_id IS NULL"""


def periodic_inventory_settlement_query(
    *, database: str, as_of: str, history_window_days: int = 84
) -> str:
    """Return Bronze/Silver inventory snapshots for periodic settlements.

    The Silver movement fact preserves the event's absolute
    ``remaining_quantity`` and business sequence.  The caller applies the
    safe-contiguous-cutoff rule; this query deliberately does not invent a
    quantity by summing deltas.
    """
    database_name = _identifier(database, "database")
    start = _sql_literal(_window_start(as_of, history_window_days))
    end = _sql_literal(as_of)
    return f"""SELECT
  store_id,
  ingredient_id,
  CAST(inventory_sequence AS varchar) AS inventory_sequence,
  event_id,
  CAST(remaining_quantity AS varchar) AS remaining_quantity
FROM {_table_name(database_name, "fact_inventory_movement")}
WHERE occurred_at >= from_iso8601_timestamp('{start}')
  AND occurred_at < from_iso8601_timestamp('{end}')
  {_PERIODIC_DEMO_EXCLUSION}
ORDER BY store_id, ingredient_id, inventory_sequence"""


def _source_ctes(
    domain: str,
    database: str,
    historical_run_id: str | None = None,
    *,
    as_of: str | None = None,
    history_window_days: int = 84,
) -> str:
    database_name = _identifier(database, "database")
    if as_of is not None:
        start = _sql_literal(_window_start(as_of, history_window_days))
        time_filter = (
            f"occurred_at >= from_iso8601_timestamp('{start}') "
            f"AND occurred_at < from_iso8601_timestamp('{_sql_literal(as_of)}')"
        )
        lineage_filter = _PERIODIC_DEMO_EXCLUSION
    else:
        assert historical_run_id is not None
        run_id = _sql_literal(historical_run_id)
        time_filter = ""
        lineage_filter = (
            "AND source = 'historical-generator' "
            f"AND run_id = '{run_id}'"
        )
    if domain == "ingredient":
        return f"""scoped AS (
  SELECT
    store_id,
    ingredient_id AS entity_id,
    date(occurred_at AT TIME ZONE 'Asia/Seoul') AS business_date,
    hour(occurred_at AT TIME ZONE 'Asia/Seoul') AS hour_of_day,
    CAST(-quantity_delta AS decimal(18,4)) AS quantity
  FROM {_table_name(database_name, "fact_inventory_movement")}
  WHERE {time_filter or "1 = 1"}
    {lineage_filter}
    AND movement_type = 'CONSUMPTION'
)"""
    if domain == "menu":
        return f"""scoped AS (
  SELECT
    store_id,
    menu_id AS entity_id,
    date(occurred_at AT TIME ZONE 'Asia/Seoul') AS business_date,
    hour(occurred_at AT TIME ZONE 'Asia/Seoul') AS hour_of_day,
    CAST(quantity AS decimal(18,4)) AS quantity
  FROM {_table_name(database_name, "fact_order_item")}
  WHERE {time_filter or "1 = 1"}
    {lineage_filter}
)"""
    raise ValueError(f"unsupported baseline domain: {domain}")


def _level_projection(level: str, domain: str) -> tuple[str, str]:
    entity = "ingredient_id" if domain == "ingredient" else "menu_id"
    if level == "store":
        keys = f"store_id, entity_id AS {entity}, day_of_week, hour_of_day"
        groups = "store_id, entity_id, day_of_week, hour_of_day"
    elif level == "area":
        keys = f"area_id, entity_id AS {entity}, day_of_week, hour_of_day"
        groups = "area_id, entity_id, day_of_week, hour_of_day"
    elif level == "cohort":
        keys = (
            "commercial_type, store_size_bucket, seat_count_bucket, "
            f"entity_id AS {entity}, day_of_week, hour_of_day"
        )
        groups = (
            "commercial_type, store_size_bucket, seat_count_bucket, "
            "entity_id, day_of_week, hour_of_day"
        )
    else:
        raise ValueError(f"unsupported baseline level: {level}")
    return keys, groups


def _output_group_keys(level: str, domain: str) -> str:
    entity = "ingredient_id" if domain == "ingredient" else "menu_id"
    if level == "store":
        return f"store_id, {entity}, day_of_week, hour_of_day"
    if level == "area":
        return f"area_id, {entity}, day_of_week, hour_of_day"
    if level == "cohort":
        return (
            "commercial_type, store_size_bucket, seat_count_bucket, "
            f"{entity}, day_of_week, hour_of_day"
        )
    raise ValueError(f"unsupported baseline level: {level}")


def _output_select_keys(level: str, domain: str) -> str:
    entity = "ingredient_id" if domain == "ingredient" else "menu_id"
    if level == "store":
        return f"store_id, {entity}, day_of_week, hour_of_day"
    if level == "area":
        return f"area_id, {entity}, day_of_week, hour_of_day"
    if level == "cohort":
        return (
            "commercial_type, store_size_bucket, seat_count_bucket, "
            f"{entity}, day_of_week, hour_of_day"
        )
    raise ValueError(f"unsupported baseline level: {level}")


def _sql_literal(value: str) -> str:
    return value.replace("'", "''")


def _identifier(value: str, kind: str) -> str:
    if not _IDENTIFIER_PATTERN.fullmatch(value):
        raise ValueError(f"invalid {kind} identifier: {value!r}")
    return value


def _table_name(database: str, table: str) -> str:
    return f"{database}.{table}"


def _window_start(as_of: str, history_window_days: int) -> str:
    from datetime import datetime, timedelta

    parsed = datetime.fromisoformat(as_of.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("as_of must be timezone-aware")
    return (parsed - timedelta(days=history_window_days)).isoformat()


def _periodic_bounds(as_of: str, history_window_days: int) -> str:
    start = _sql_literal(_window_start(as_of, history_window_days))
    end = _sql_literal(as_of)
    return f"""bounds AS (
  SELECT
    date(from_iso8601_timestamp('{start}') AT TIME ZONE 'Asia/Seoul') AS min_date,
    date((from_iso8601_timestamp('{end}') - interval '1' second)
      AT TIME ZONE 'Asia/Seoul') AS max_date
)"""
