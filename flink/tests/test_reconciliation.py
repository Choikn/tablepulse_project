"""reconciliation 윈도우 메타데이터 테스트."""

from __future__ import annotations

from datetime import UTC, datetime

from tablepulse_realtime.reconciliation import (
    ReconciliationAccumulator,
    RecordOutcome,
    window_start_ms,
)

# 5-minute windows on ingested_at. 1_700_000_100_000 is a 300_000 ms boundary.
START = 1_700_000_100_000
W0 = START + 150_000  # 첫 윈도우 중간
W1 = START + 300_000  # 다음 윈도우 시작


def test_window_start_is_five_minute_floor() -> None:
    assert window_start_ms(W0) == START
    assert window_start_ms(START + 299_999) == START
    assert window_start_ms(W1) == START + 300_000


def test_input_record_count_invariant() -> None:
    acc = ReconciliationAccumulator("STORE-001", "ING-001")
    start = window_start_ms(W0)
    for outcome in (
        RecordOutcome.ACCEPTED,
        RecordOutcome.ACCEPTED,
        RecordOutcome.ACCEPTED,
        RecordOutcome.DUPLICATE,
        RecordOutcome.PARSE_REJECT,
        RecordOutcome.CONTRACT_REJECT,
        RecordOutcome.CONTRACT_REJECT,
    ):
        acc.observe(W0, outcome)

    counters = acc.counters(start)
    assert counters.accepted_count == 3
    assert counters.duplicate_count == 1
    assert counters.parse_reject_count == 1
    assert counters.contract_reject_count == 2
    assert counters.input_record_count == 7
    assert counters.input_record_count == (
        counters.parse_reject_count
        + counters.contract_reject_count
        + counters.duplicate_count
        + counters.accepted_count
    )


def test_close_window_emits_record_with_frontier_and_ttl() -> None:
    acc = ReconciliationAccumulator("STORE-001", "ING-001")
    acc.observe(W0, RecordOutcome.ACCEPTED)
    acc.observe(W0, RecordOutcome.DUPLICATE)
    acc.observe(W1, RecordOutcome.ACCEPTED)  # 다른 윈도우, 건드리지 않음

    start = window_start_ms(W0)
    record = acc.close_window(
        start,
        max_seen_sequence=50,
        last_contiguous_sequence=48,
        unresolved_gap_count=2,
        ttl_seconds=7 * 24 * 3600,
    )

    assert record.input_record_count == 2
    assert record.accepted_count == 1
    assert record.duplicate_count == 1
    assert record.max_seen_sequence == 50
    assert record.last_contiguous_sequence == 48
    assert record.unresolved_gap_count == 2
    assert record.window_start == datetime.fromtimestamp(start / 1000, tz=UTC)
    assert record.window_start.second == 0
    assert record.ttl == int(start / 1000) + 7 * 24 * 3600

    # close 후 윈도우는 소비된다. 다른 윈도우는 그대로 남는다
    assert acc.counters(start).input_record_count == 0
    assert acc.counters(window_start_ms(W1)).input_record_count == 1


def test_close_window_write_uses_recon_prefix() -> None:
    acc = ReconciliationAccumulator("STORE-001", "ING-001")
    acc.observe(W0, RecordOutcome.ACCEPTED)
    write = acc.close_window_write(
        window_start_ms(W0),
        max_seen_sequence=1,
        last_contiguous_sequence=1,
        unresolved_gap_count=0,
    )
    assert write.pk == "RECON#STORE#STORE-001#INGREDIENT#ING-001"
    assert write.sk.startswith("WINDOW#")
