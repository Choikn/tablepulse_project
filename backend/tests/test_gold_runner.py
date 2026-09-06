from datetime import UTC, datetime

import pytest
from backend.app.gold_runner import (
    PeriodicGoldRun,
    candidate_table_name,
    current_pointer,
    generated_run_id,
)


def test_run_freezes_window_and_all_six_pointer_locations() -> None:
    run = PeriodicGoldRun("run-1", "ref-1", datetime(2026, 9, 6, tzinfo=UTC))
    assert run.window_start == datetime(2026, 6, 14, tzinfo=UTC)
    pointer = current_pointer("lake", run)
    assert len(pointer["datasets"]) == 7


def test_candidate_table_name_sanitizes_identifier() -> None:
    assert candidate_table_name("fact_order", "gold-2026/09/06") == (
        "fact_order__candidate__gold_2026_09_06"
    )


def test_run_requires_aware_as_of_and_positive_window() -> None:
    with pytest.raises(ValueError):
        PeriodicGoldRun("run", "ref", datetime(2026, 9, 6))
    with pytest.raises(ValueError):
        PeriodicGoldRun("run", "ref", datetime(2026, 9, 6, tzinfo=UTC), 0)


def test_generated_run_id_is_observable() -> None:
    assert generated_run_id(datetime(2026, 9, 6, 12, 30, tzinfo=UTC)) == (
        "gold-20260906-123000"
    )
