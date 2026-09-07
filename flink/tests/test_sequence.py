"""비즈니스 시퀀스 연속성 추적 테스트."""

from __future__ import annotations

from tablepulse_realtime.sequence import SequenceTracker


def test_in_order_stream_advances_frontier() -> None:
    t = SequenceTracker(grace_ms=1000)
    for seq in (1, 2, 3):
        result = t.observe(seq, event_time_ms=seq * 10)
        assert result.newly_contiguous == (seq,)
        assert result.duplicate is False
    assert t.last_contiguous_sequence == 3
    assert t.unresolved_gap_count == 0


def test_cold_start_adopts_first_sequence_as_baseline() -> None:
    # 오퍼레이터가 이미 진행 중인 스트림에 합류: 첫 관측 시퀀스가 724.
    t = SequenceTracker(grace_ms=1000)
    r = t.observe(724, event_time_ms=724_000)
    assert r.duplicate is False
    assert r.buffered is False
    assert r.newly_contiguous == (724,)
    assert t.last_contiguous_sequence == 724
    assert t.max_seen_sequence == 724
    assert t.unresolved_gap_count == 0  # 1..723은 합류 이전이라 gap 아님

    # 이후는 평범하게 연속 전진
    assert t.observe(725, 725_000).newly_contiguous == (725,)
    r727 = t.observe(727, 727_000)  # 726에만 gap
    assert r727.buffered is True
    assert t.unresolved_gap_count == 1
    assert t.observe(726, 726_000).newly_contiguous == (726, 727)
    assert t.last_contiguous_sequence == 727


def test_cold_start_from_sequence_one_is_unchanged() -> None:
    t = SequenceTracker(grace_ms=1000)
    assert t.observe(1, 10).newly_contiguous == (1,)
    assert t.last_contiguous_sequence == 1


def test_duplicate_sequence_is_flagged_and_ignored() -> None:
    t = SequenceTracker()
    t.observe(1, 10)
    t.observe(2, 20)

    result = t.observe(2, 25)
    assert result.duplicate is True
    assert result.newly_contiguous == ()
    assert t.last_contiguous_sequence == 2


def test_out_of_order_buffers_then_drains() -> None:
    t = SequenceTracker(grace_ms=1000)

    assert t.observe(1, 10).newly_contiguous == (1,)
    # 4 arrives before 2 and 3
    r4 = t.observe(4, 40)
    assert r4.buffered is True
    assert r4.newly_contiguous == ()
    assert t.max_seen_sequence == 4
    assert t.unresolved_gap_count == 2  # 2 and 3 missing
    assert t.pending_sequences() == (4,)

    assert t.observe(3, 30).newly_contiguous == ()  # still gap at 2
    r2 = t.observe(2, 20)
    assert r2.newly_contiguous == (2, 3, 4)  # frontier drains through buffer
    assert t.last_contiguous_sequence == 4
    assert t.unresolved_gap_count == 0


def test_gap_ages_from_pending_to_confirmed_after_grace() -> None:
    t = SequenceTracker(grace_ms=1000)
    t.observe(1, 0)
    t.observe(3, 500)  # 2에 gap을 연다. first seen = t=500

    assert t.age_gaps(now_ms=1000) == ()  # 500ms elapsed < grace
    assert t.has_confirmed_gap is False

    assert t.age_gaps(now_ms=1500) == (2,)  # 1000ms elapsed >= grace
    assert t.has_confirmed_gap is True
    assert t.unresolved_gap_count == 1

    # self-healing: 늦게 온 이벤트가 그래도 frontier를 drain한다
    assert t.observe(2, 1600).newly_contiguous == (2, 3)
    assert t.unresolved_gap_count == 0
    assert t.has_confirmed_gap is False


def test_settlement_fast_forwards_frontier_and_clears_gaps() -> None:
    t = SequenceTracker()
    t.observe(1, 0)
    t.observe(2, 10)
    t.observe(5, 50)  # 3, 4에 gap
    assert t.unresolved_gap_count == 2

    drained = t.apply_settlement(settled_sequence=4)
    assert drained == (5,)  # 5 was buffered, becomes contiguous after cutoff
    assert t.last_contiguous_sequence == 5
    assert t.unresolved_gap_count == 0

    # frontier 아래의 오래된 settlement는 no-op
    assert t.apply_settlement(settled_sequence=2) == ()
    assert t.last_contiguous_sequence == 5
