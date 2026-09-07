from __future__ import annotations

from datetime import UTC, datetime

from recon import windows


def test_floor_to_window_5min() -> None:
    dt = datetime(2026, 9, 4, 13, 7, 42, tzinfo=UTC)
    assert windows.floor_to_window(dt) == datetime(2026, 9, 4, 13, 5, tzinfo=UTC)


def test_target_window_start_applies_lag() -> None:
    now = datetime(2026, 9, 4, 13, 22, 10, tzinfo=UTC)
    # 20분 lag → 13:02:10 → floor 13:00
    assert windows.target_window_start(now, 20) == datetime(
        2026, 9, 4, 13, 0, tzinfo=UTC
    )


def test_window_sk_matches_flink_format() -> None:
    w = datetime(2026, 9, 4, 4, 0, tzinfo=UTC)
    assert windows.window_sk(w) == "WINDOW#2026-09-04T04:00"


def test_kst_partition_single_hour() -> None:
    # UTC 04:00–04:05 → KST 13:00–13:05 → hour 13만
    w = datetime(2026, 9, 4, 4, 0, tzinfo=UTC)
    parts = windows.kst_partition_tuples(w, windows.window_end(w))
    assert parts == [
        {"year": "2026", "month": "09", "day": "04", "hour": "13"}
    ]


def test_kst_partition_straddles_hour_boundary() -> None:
    # UTC 04:57–05:02 → KST 13:57–14:02 → hour 13, 14
    w = datetime(2026, 9, 4, 4, 57, tzinfo=UTC)
    parts = windows.kst_partition_tuples(w, windows.window_end(w))
    assert [p["hour"] for p in parts] == ["13", "14"]


def test_kst_partition_straddles_day_boundary() -> None:
    # UTC 14:58–15:03 → KST 23:58–00:03(다음날) → day 04 h23, day 05 h00
    w = datetime(2026, 9, 4, 14, 58, tzinfo=UTC)
    parts = windows.kst_partition_tuples(w, windows.window_end(w))
    assert (parts[0]["day"], parts[0]["hour"]) == ("04", "23")
    assert (parts[1]["day"], parts[1]["hour"]) == ("05", "00")


def test_kst_date_tuples_range() -> None:
    lo = datetime(2026, 9, 2, 0, 0, tzinfo=UTC)
    hi = datetime(2026, 9, 4, 4, 5, tzinfo=UTC)
    dates = windows.kst_date_tuples(lo, hi)
    assert {d["day"] for d in dates} == {"02", "03", "04"}
    assert all(set(d) == {"year", "month", "day"} for d in dates)
