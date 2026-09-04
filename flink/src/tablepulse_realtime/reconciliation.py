"""``(store_id, ingredient_id)`` 단위 5분 reconciliation 윈도우 메타데이터.

윈도우는 ``occurred_at`` 이 아니라 ``ingested_at``(Bronze 도착 시각) 기준으로
자른다 — TRE-29가 이걸 ``Bronze raw_record_count`` 와 비교한다. accumulator가
보장하는 불변식:

    input_record_count
        = parse_reject_count + contract_reject_count + duplicate_count + accepted_count

시퀀스 frontier 필드(``max_seen_sequence`` / ``last_contiguous_sequence`` /
``unresolved_gap_count``)는 누적 상태이며, 윈도우를 닫을 때 살아있는
``SequenceTracker`` 에서 가져온다.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from tablepulse_realtime.projections import (
    ReconciliationWindowRecord,
    reconciliation_window_write,
)

WINDOW_MS = 300_000


class RecordOutcome(StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    PARSE_REJECT = "parse_reject"
    CONTRACT_REJECT = "contract_reject"


def window_start_ms(ingested_at_ms: int) -> int:
    return (ingested_at_ms // WINDOW_MS) * WINDOW_MS


@dataclass(slots=True)
class WindowCounters:
    accepted_count: int = 0
    duplicate_count: int = 0
    parse_reject_count: int = 0
    contract_reject_count: int = 0

    def observe(self, outcome: RecordOutcome) -> None:
        if outcome is RecordOutcome.ACCEPTED:
            self.accepted_count += 1
        elif outcome is RecordOutcome.DUPLICATE:
            self.duplicate_count += 1
        elif outcome is RecordOutcome.PARSE_REJECT:
            self.parse_reject_count += 1
        elif outcome is RecordOutcome.CONTRACT_REJECT:
            self.contract_reject_count += 1

    @property
    def input_record_count(self) -> int:
        return (
            self.parse_reject_count
            + self.contract_reject_count
            + self.duplicate_count
            + self.accepted_count
        )


class ReconciliationAccumulator:
    """한 key의 레코드를 ``ingested_at`` 5분 윈도우로 집계한다."""

    def __init__(self, store_id: str, ingredient_id: str) -> None:
        self.store_id = store_id
        self.ingredient_id = ingredient_id
        self._windows: dict[int, WindowCounters] = {}

    def observe(self, ingested_at_ms: int, outcome: RecordOutcome) -> int:
        start = window_start_ms(ingested_at_ms)
        self._windows.setdefault(start, WindowCounters()).observe(outcome)
        return start

    def counters(self, start: int) -> WindowCounters:
        return self._windows.get(start, WindowCounters())

    def close_window(
        self,
        start: int,
        *,
        max_seen_sequence: int,
        last_contiguous_sequence: int,
        unresolved_gap_count: int,
        ttl_seconds: int | None = None,
    ) -> ReconciliationWindowRecord:
        counters = self._windows.pop(start, WindowCounters())
        window_start = datetime.fromtimestamp(start / 1000, tz=UTC)
        ttl = None
        if ttl_seconds is not None:
            ttl = int(start / 1000) + ttl_seconds
        return ReconciliationWindowRecord(
            store_id=self.store_id,
            ingredient_id=self.ingredient_id,
            window_start=window_start,
            input_record_count=counters.input_record_count,
            accepted_count=counters.accepted_count,
            duplicate_count=counters.duplicate_count,
            parse_reject_count=counters.parse_reject_count,
            contract_reject_count=counters.contract_reject_count,
            max_seen_sequence=max_seen_sequence,
            last_contiguous_sequence=last_contiguous_sequence,
            unresolved_gap_count=unresolved_gap_count,
            ttl=ttl,
        )

    def close_window_write(self, start: int, **kwargs: object):
        return reconciliation_window_write(self.close_window(start, **kwargs))  # type: ignore[arg-type]
