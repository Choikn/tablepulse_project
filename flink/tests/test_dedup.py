"""event_id 중복 제거 테스트."""

from __future__ import annotations

from tablepulse_realtime.dedup import EventIdDedup


def test_first_sighting_passes_repeat_is_duplicate() -> None:
    dedup = EventIdDedup()

    assert dedup.is_duplicate("evt-1") is False
    assert dedup.is_duplicate("evt-1") is True
    assert dedup.is_duplicate("evt-1") is True
    assert dedup.is_duplicate("evt-2") is False

    assert dedup.duplicate_count == 2
    assert dedup.seen_count() == 2
