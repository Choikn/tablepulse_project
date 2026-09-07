from __future__ import annotations

from recon import correction


def _row(seq: int, rq: str, eid: str = "", et: str = "inventory_consumed") -> dict:
    return {
        "inventory_sequence": str(seq),
        "remaining_quantity": rq,
        "event_id": eid or f"evt-{seq}",
        "event_type": et,
    }


def test_contiguous_run_advances_cutoff_to_last() -> None:
    rows = correction.parse_targeted_rows(
        [_row(101, "990"), _row(102, "980"), _row(103, "970")]
    )
    res = correction.compute(rows, current_settled_sequence=100, current_settlement_version=4)
    assert res.settled is True
    assert res.new_settled_sequence == 103
    assert res.new_settled_quantity == "970"
    assert res.new_settlement_version == 5
    assert res.source_event_ids == ["evt-101", "evt-102", "evt-103"]


def test_gap_stops_cutoff_before_missing_sequence() -> None:
    # 101,102 있고 103 없음, 104 있음 → cutoff는 102
    rows = correction.parse_targeted_rows([_row(101, "990"), _row(102, "980"), _row(104, "960")])
    res = correction.compute(rows, current_settled_sequence=100, current_settlement_version=4)
    assert res.new_settled_sequence == 102
    assert res.new_settled_quantity == "980"


def test_no_progress_when_first_expected_missing() -> None:
    rows = correction.parse_targeted_rows([_row(105, "900")])
    res = correction.compute(rows, current_settled_sequence=100, current_settlement_version=4)
    assert res.settled is False
    assert res.new_settled_sequence == 100
    assert res.reason == "no_contiguous_progress"


def test_cold_start_adopts_min_sequence_when_never_settled() -> None:
    # settled_sequence=0 이고 targeted 쿼리가 시퀀스 1이 아니라 470부터 시작.
    rows = correction.parse_targeted_rows(
        [_row(470, "5000"), _row(471, "4990"), _row(472, "4980")]
    )
    res = correction.compute(rows, current_settled_sequence=0, current_settlement_version=0)
    assert res.settled is True
    assert res.new_settled_sequence == 472
    assert res.new_settled_quantity == "4980"
    assert res.new_settlement_version == 1


def test_cold_start_still_stops_at_gap() -> None:
    rows = correction.parse_targeted_rows(
        [_row(470, "5000"), _row(471, "4990"), _row(473, "4970")]
    )
    res = correction.compute(rows, current_settled_sequence=0, current_settlement_version=0)
    assert res.new_settled_sequence == 471
    assert res.new_settled_quantity == "4990"


def test_remaining_quantity_conflict_at_sequence_stops_before_it() -> None:
    rows = correction.parse_targeted_rows(
        [_row(101, "990"), _row(102, "980", "a"), _row(102, "999", "b")]
    )
    res = correction.compute(rows, current_settled_sequence=100, current_settlement_version=4)
    assert res.new_settled_sequence == 101
    assert res.conflict is True
    assert res.settled is True


def test_conflict_at_first_sequence_yields_no_progress() -> None:
    rows = correction.parse_targeted_rows([_row(101, "990", "a"), _row(101, "1", "b")])
    res = correction.compute(rows, current_settled_sequence=100, current_settlement_version=4)
    assert res.settled is False
    assert res.conflict is True
    assert res.reason == "remaining_quantity_conflict"


def test_rows_at_or_below_current_settled_are_ignored() -> None:
    rows = correction.parse_targeted_rows(
        [_row(99, "1"), _row(100, "2"), _row(101, "990"), _row(102, "980")]
    )
    res = correction.compute(rows, current_settled_sequence=100, current_settlement_version=7)
    assert res.new_settled_sequence == 102
    assert res.new_settlement_version == 8


def test_decimal_quantity_preserved_as_string() -> None:
    rows = correction.parse_targeted_rows([_row(101, "5000.00")])
    res = correction.compute(rows, current_settled_sequence=100, current_settlement_version=1)
    assert res.new_settled_quantity == "5000.00"
