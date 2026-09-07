from __future__ import annotations

from datetime import UTC, datetime

from recon import sql


def test_count_query_prunes_partitions_and_filters_utc_window() -> None:
    q = sql.build_count_query(
        database="tablepulse_dev_lake",
        table="bronze_events",
        event_types=("inventory_consumed", "inventory_received"),
        partitions=[
            {"year": "2026", "month": "09", "day": "04", "hour": "13"},
            {"year": "2026", "month": "09", "day": "04", "hour": "14"},
        ],
        w_start=datetime(2026, 9, 4, 4, 57, tzinfo=UTC),
        w_end=datetime(2026, 9, 4, 5, 2, tzinfo=UTC),
    )
    assert "tablepulse_dev_lake.bronze_events" in q
    assert "part_source = 'realtime'" in q
    assert "part_event_type IN ('inventory_consumed', 'inventory_received')" in q
    assert "year = '2026' AND month = '09' AND day = '04' AND hour = '13'" in q
    assert " OR " in q  # 두 파티션이 OR로 묶임
    assert "from_iso8601_timestamp(ingested_at) >= from_iso8601_timestamp('2026-09-04T04:57:00+00:00')" in q
    assert "GROUP BY 1, 2" in q


def test_targeted_query_scopes_key_and_sequence() -> None:
    q = sql.build_targeted_query(
        database="db",
        table="bronze_events",
        store_id="STORE-001",
        ingredient_id="ING-101",
        partitions=[{"year": "2026", "month": "09", "day": "03"}],
        after_sequence=1250,
    )
    assert "json_extract_scalar(data, '$.store_id') = 'STORE-001'" in q
    assert "json_extract_scalar(data, '$.ingredient_id') = 'ING-101'" in q
    assert "AS bigint) > 1250" in q
    assert "ORDER BY inventory_sequence" in q
    assert "day = '03'" in q
    assert "hour =" not in q  # day-level prune, hour 술어 없음


def test_sql_escapes_single_quote() -> None:
    q = sql.build_targeted_query(
        database="db",
        table="t",
        store_id="O'Brien",
        ingredient_id="x",
        partitions=[],
        after_sequence=0,
    )
    assert "'O''Brien'" in q
