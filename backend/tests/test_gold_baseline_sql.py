from backend.app.gold_baseline_sql import (
    BASELINE_SPECS,
    SEAT_COUNT_BUCKET_SQL,
    build_baseline_ctas,
    build_hq_store_daily_ctas,
    periodic_reference_coverage_query,
    reference_coverage_query,
    reference_table_queries,
    validation_queries,
)


def _spec(dataset: str):
    return next(spec for spec in BASELINE_SPECS if spec.dataset == dataset)


def test_defines_exact_six_baseline_datasets() -> None:
    assert {spec.dataset for spec in BASELINE_SPECS} == {
        "store_ingredient_consumption_baseline",
        "area_ingredient_consumption_baseline",
        "cohort_ingredient_consumption_baseline",
        "store_menu_sales_baseline",
        "area_menu_sales_baseline",
        "cohort_menu_sales_baseline",
    }


def test_ingredient_ctas_scopes_historical_consumption_and_zero_fills_hours() -> None:
    sql = build_baseline_ctas(
        _spec("store_ingredient_consumption_baseline"),
        database="tablepulse_dev_lake",
        historical_run_id="20260801-34",
        processing_run_id="gold-smoke-1",
        output_location="s3://lake/gold/store_ingredient_consumption_baseline/current/",
    )

    assert "source = 'historical-generator'" in sql
    assert "run_id = '20260801-34'" in sql
    assert "movement_type = 'CONSUMPTION'" in sql
    assert "CAST(-quantity_delta AS decimal(18,4))" in sql
    assert "CROSS JOIN calendar" in sql
    assert "CROSS JOIN hours" in sql
    assert "coalesce(o.hourly_quantity, CAST(0 AS decimal(18,4)))" in sql
    assert "f.business_date >= CAST(r.opened_at AS date)" in sql
    assert "CAST(avg(hourly_quantity) AS decimal(18,4)) AS baseline_rate" in sql
    assert "HAVING sum(observation_count) > 0" in sql


def test_menu_ctas_uses_order_items_and_does_not_apply_consumption_filter() -> None:
    sql = build_baseline_ctas(
        _spec("area_menu_sales_baseline"),
        database="tablepulse_dev_lake",
        historical_run_id="run-a",
        processing_run_id="gold-a",
        output_location="s3://lake/gold/area_menu_sales_baseline/current/",
    )

    assert "tablepulse_dev_lake.fact_order_item" in sql
    assert "CAST(quantity AS decimal(18,4))" in sql
    assert "movement_type = 'CONSUMPTION'" not in sql
    assert "area_id, entity_id AS menu_id" in sql


def test_periodic_ctas_excludes_synthetic_demo_runs() -> None:
    sql = build_baseline_ctas(
        _spec("store_menu_sales_baseline"),
        database="tablepulse_dev_lake",
        as_of="2026-09-06T00:00:00+09:00",
        history_window_days=84,
        processing_run_id="periodic-1",
        output_location="s3://lake/gold/runs/periodic-1/",
        output_table="store_menu_sales_baseline__periodic_1",
    )
    assert "occurred_at >= from_iso8601_timestamp" in sql
    assert "occurred_at < from_iso8601_timestamp" in sql
    assert "source = 'historical-generator'" not in sql
    assert "run_id NOT LIKE 'recon-demo-%'" in sql
    assert (
        "CREATE TABLE tablepulse_dev_lake.store_menu_sales_baseline__periodic_1"
        in sql
    )


def test_hq_daily_ctas_uses_canonical_silver_and_daily_grain() -> None:
    sql = build_hq_store_daily_ctas(
        database="tablepulse_dev_lake",
        processing_run_id="gold-1",
        output_location="s3://lake/gold/hq/runs/gold-1/",
        as_of="2026-09-06T00:00:00+09:00",
    )
    assert "fact_order" in sql and "fact_order_item" in sql
    assert "count(DISTINCT order_id)" in sql
    assert "sum(total_amount)" in sql
    assert "sum(quantity)" in sql
    assert "source =" not in sql
    assert "business_date" in sql


def test_periodic_coverage_is_window_scoped_and_source_independent() -> None:
    sql = periodic_reference_coverage_query(
        database="tablepulse_dev_lake",
        as_of="2026-09-06T00:00:00+09:00",
    )
    assert "from_iso8601_timestamp" in sql
    assert "source = 'historical-generator'" not in sql
    assert "run_id NOT LIKE 'recon-demo-%'" in sql


def test_cohort_ctas_uses_existing_store_size_and_explicit_seat_buckets() -> None:
    sql = build_baseline_ctas(
        _spec("cohort_ingredient_consumption_baseline"),
        database="tablepulse_dev_lake",
        historical_run_id="run-a",
        processing_run_id="gold-a",
        output_location="s3://lake/gold/cohort/current/",
    )

    assert "r.store_size AS store_size_bucket" in sql
    assert SEAT_COUNT_BUCKET_SQL in sql
    assert "commercial_type, store_size_bucket, seat_count_bucket" in sql
    assert "entity_id AS ingredient_id" in sql


def test_reference_queries_are_snapshot_scoped() -> None:
    queries = reference_table_queries(
        database="tablepulse_dev_lake",
        bucket="tablepulse-dev-lake",
        snapshot_id="ref-20260905",
    )
    joined = "\n".join(queries)

    assert "reference/snapshot_id=ref-20260905/store/" in joined
    assert "reference/snapshot_id=ref-20260905/area/" in joined
    assert "tre45_reference_store" in joined
    assert "tre45_reference_area" in joined


def test_reference_coverage_checks_both_gold_input_facts() -> None:
    sql = reference_coverage_query(
        database="tablepulse_dev_lake", historical_run_id="20260801-34"
    )

    assert "tablepulse_dev_lake.fact_inventory_movement" in sql
    assert "tablepulse_dev_lake.fact_order_item" in sql
    assert "source = 'historical-generator'" in sql
    assert "run_id = '20260801-34'" in sql


def test_athena_identifiers_are_unquoted_and_validated() -> None:
    queries = reference_table_queries(
        database="tablepulse_dev_lake", bucket="lake", snapshot_id="ref-1"
    )
    joined = "\n".join(queries)
    assert '"tablepulse_dev_lake".' not in joined
    assert "tablepulse_dev_lake.tre45_reference_store" in joined
    assert "tablepulse_dev_lake.tre45_reference_area" in joined

    for invalid in ("foo; DROP TABLE bar", "foo.bar", 'foo"'):
        try:
            reference_table_queries(database=invalid, bucket="lake", snapshot_id="ref")
        except ValueError:
            pass
        else:
            raise AssertionError(f"invalid database identifier accepted: {invalid!r}")


def test_validation_checks_metrics_duplicate_grain_and_row_count() -> None:
    queries = validation_queries(
        _spec("store_menu_sales_baseline"), database="tablepulse_dev_lake"
    )
    names = [name for name, _ in queries]

    assert names == [
        "store_menu_sales_baseline:invalid_metrics",
        "store_menu_sales_baseline:duplicate_grain",
        "store_menu_sales_baseline:row_count",
    ]
    assert all("entity_id" not in sql for _, sql in queries)
    assert "menu_id" in queries[1][1]
