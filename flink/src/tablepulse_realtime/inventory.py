"""``(store_id, ingredient_id)`` 단위 inventory 실시간 projection.

순수 상태 머신 — ``main`` 의 PyFlink ``KeyedCoProcessFunction`` 이 각 속성을
keyed state로 뒷받침하고 여기로 위임하므로, 로직은 클러스터 없이 테스트할 수 있다.

모델 (``docs/data-processing/04-realtime-processing.md`` §2 / §3 / §9):

    settled O   →  settled_quantity + cutoff 이후 live delta
    settled X   →  provisional_remaining_quantity
                   (가장 높은 contiguous 이벤트의 ``data.remaining_quantity``)
    둘 다 없음  →  None

settlement(Bronze 대조를 거친 값)이 오면 provisional을 항상 이긴다. provisional은
settlement이 도달하기 전 절대 재고를 노출하기 위한 self-served 앵커다 — 모든 재고
이벤트가 이미 ``remaining_quantity`` 를 실어 오므로 별도 조회/PostgreSQL이 필요 없다.

settlement cutoff 위의 live delta는 이벤트별로 보관하지 않고, 5분 correction
bucket(``bucket_start / bucket_end / min_sequence / max_sequence / delta_sum /
count``)으로 접어 넣는다. 더 새로운 settlement가 오면 새 cutoff보다 확실히 위가
아닌 bucket은 버린다(그 효과는 이제 ``settled_quantity`` 안에 있음). 미정산 tail만
남는다. (``04`` §10: serialization 형태는 강제 아님, settled base + post-settlement
delta 재구성만 가능하면 됨.)

``recent_consumption_quantity_1h`` 는 CONSUMPTION만(입고 제외) 최근 1시간의
``consumed_quantity`` **합**이다. rate(시간당) 변환은 Decision Service가 조회 시
수행한다 (``05`` §180). 음수가 되지 않는다.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from tablepulse_realtime.projections import InventoryStateRecord
from tablepulse_realtime.sequence import SequenceTracker
from tablepulse_realtime.settlement import SettlementMessage

BUCKET_MS = 300_000  # 5분
CONSUMPTION_WINDOW_MS = 3_600_000  # 1시간
_ZERO = Decimal("0")


class MovementKind(StrEnum):
    CONSUMPTION = "consumption"
    RECEIPT = "receipt"


@dataclass(slots=True)
class CorrectionBucket:
    bucket_start_ms: int
    bucket_end_ms: int
    min_sequence: int
    max_sequence: int
    delta_sum: Decimal
    count: int
    # Keep sequence-level deltas so a settlement cutoff that falls in the
    # middle of a five-minute bucket can retain only the post-cutoff tail.
    # Older pickled projectors may not have this attribute; those straddling
    # buckets are conservatively not re-based until new state is available.
    deltas: dict[int, Decimal] = field(default_factory=dict)


@dataclass(slots=True)
class _LiveDelta:
    kind: MovementKind
    signed_delta: Decimal
    occurred_at: datetime
    event_time_ms: int
    remaining_quantity: Decimal | None = None


@dataclass(slots=True)
class InventoryProjector:
    grace_ms: int = 120_000
    unit: str | None = None
    settled_sequence: int = 0
    settled_quantity: Decimal = _ZERO
    settlement_version: int = 0
    last_applied_sequence: int = 0
    last_receipt_at: datetime | None = None
    straddle_drops: int = 0
    # settlement 전 절대 재고 앵커: 가장 높은 contiguous 이벤트의 remaining_quantity
    provisional_remaining_quantity: Decimal | None = None
    provisional_remaining_sequence: int = 0
    _tracker: SequenceTracker = field(default=None)  # type: ignore[assignment]
    _buffered: dict[int, _LiveDelta] = field(default_factory=dict)
    _buckets: dict[int, CorrectionBucket] = field(default_factory=dict)
    _consumption_ring: dict[int, Decimal] = field(default_factory=dict)
    _latest_event_ms: int = 0

    def __post_init__(self) -> None:
        if self._tracker is None:
            self._tracker = SequenceTracker(grace_ms=self.grace_ms)

    # -- 이벤트 ------------------------------------------------------------

    def apply_event(
        self,
        *,
        store_id: str,
        ingredient_id: str,
        kind: MovementKind,
        sequence: int,
        consumed_or_received_quantity: Decimal,
        occurred_at: datetime,
        event_time_ms: int,
        unit: str,
        as_of: datetime,
        remaining_quantity: Decimal | None = None,
    ) -> InventoryStateRecord | None:
        if self.unit is None:
            self.unit = unit
        signed = (
            -consumed_or_received_quantity
            if kind is MovementKind.CONSUMPTION
            else consumed_or_received_quantity
        )
        self._latest_event_ms = max(self._latest_event_ms, event_time_ms)

        result = self._tracker.observe(sequence, event_time_ms, payload=sequence)
        if result.duplicate:
            return None

        self._buffered[sequence] = _LiveDelta(
            kind, signed, occurred_at, event_time_ms, remaining_quantity
        )
        if not result.newly_contiguous:
            return None  # gap 위에 버퍼됨. 아직 projection할 것 없음

        for seq in result.newly_contiguous:
            self._apply_contiguous(seq)
        return self._snapshot(store_id, ingredient_id, as_of)

    def _apply_contiguous(self, sequence: int) -> None:
        live = self._buffered.pop(sequence)
        if sequence <= self.settled_sequence:
            return  # 이미 settled base 안에 포함됨
        self.last_applied_sequence = max(self.last_applied_sequence, sequence)
        if (
            live.remaining_quantity is not None
            and sequence > self.provisional_remaining_sequence
        ):
            self.provisional_remaining_quantity = live.remaining_quantity
            self.provisional_remaining_sequence = sequence
        self._fold_into_bucket(sequence, live)
        if live.kind is MovementKind.CONSUMPTION:
            self._add_consumption(live.event_time_ms, -live.signed_delta)
        else:
            if self.last_receipt_at is None or live.occurred_at > self.last_receipt_at:
                self.last_receipt_at = live.occurred_at

    def _fold_into_bucket(self, sequence: int, live: _LiveDelta) -> None:
        start = (live.event_time_ms // BUCKET_MS) * BUCKET_MS
        bucket = self._buckets.get(start)
        if bucket is None:
            self._buckets[start] = CorrectionBucket(
                bucket_start_ms=start,
                bucket_end_ms=start + BUCKET_MS,
                min_sequence=sequence,
                max_sequence=sequence,
                delta_sum=live.signed_delta,
                count=1,
                deltas={sequence: live.signed_delta},
            )
            return
        bucket.min_sequence = min(bucket.min_sequence, sequence)
        bucket.max_sequence = max(bucket.max_sequence, sequence)
        bucket.delta_sum += live.signed_delta
        bucket.count += 1
        deltas = getattr(bucket, "deltas", None)
        if deltas is None:
            deltas = {}
            bucket.deltas = deltas
        deltas[sequence] = live.signed_delta

    def _add_consumption(self, event_time_ms: int, magnitude: Decimal) -> None:
        start = (event_time_ms // BUCKET_MS) * BUCKET_MS
        current = self._consumption_ring.get(start, _ZERO)
        self._consumption_ring[start] = current + magnitude
        self._prune_consumption_ring()

    def _prune_consumption_ring(self) -> None:
        floor_ms = self._latest_event_ms - CONSUMPTION_WINDOW_MS
        for start in [s for s in self._consumption_ring if s + BUCKET_MS <= floor_ms]:
            self._consumption_ring.pop(start)

    # -- settlement ------------------------------------------------------

    def apply_settlement(
        self,
        message: SettlementMessage,
        *,
        store_id: str,
        ingredient_id: str,
        as_of: datetime,
    ) -> InventoryStateRecord | None:
        # Cutoff sequence is the primary freshness boundary.  A settlement
        # produced from a later authoritative batch/reconciliation cutoff must
        # advance the base even when its producer version is lower (versions
        # are only comparable within the same cutoff).  For the same cutoff,
        # the higher revision wins; this also makes duplicate delivery
        # idempotent.
        if message.settled_sequence < self.settled_sequence:
            return None  # stale cutoff -- never roll the base back
        if (
            message.settled_sequence == self.settled_sequence
            and message.settlement_version <= self.settlement_version
        ):
            return None  # stale/equal revision at the same cutoff

        # Validate legacy buckets before mutating the base.  A pre-TRE-48
        # pickled bucket has only aggregate min/max metadata, so a straddling
        # cutoff cannot be safely re-based without losing/double-counting its
        # tail.
        for bucket in self._buckets.values():
            if bucket.min_sequence <= message.settled_sequence < bucket.max_sequence:
                if not getattr(bucket, "deltas", None):
                    return None

        self.settled_sequence = message.settled_sequence
        self.settled_quantity = message.settled_quantity
        self.settlement_version = message.settlement_version
        self.last_applied_sequence = max(
            self.last_applied_sequence, message.settled_sequence
        )

        for start in list(self._buckets):
            bucket = self._buckets[start]
            if bucket.min_sequence <= message.settled_sequence:
                # 전부 정산된 bucket은 base에 흡수된다.  컷오프가 bucket
                # 중간을 가르면 post-cutoff sequence만 재구성해야 한다.
                if bucket.max_sequence > message.settled_sequence:
                    deltas = getattr(bucket, "deltas", None)
                    if not deltas:
                        # Legacy pickled state did not retain per-sequence
                        # deltas.  Never silently double-count or lose the
                        # unknown tail; leave the settlement unapplied.
                        return None
                    retained = {
                        seq: delta
                        for seq, delta in deltas.items()
                        if seq > message.settled_sequence
                    }
                    if not retained:
                        self._buckets.pop(start)
                    else:
                        bucket.deltas = retained
                        bucket.min_sequence = min(retained)
                        bucket.max_sequence = max(retained)
                        bucket.delta_sum = sum(retained.values(), start=_ZERO)
                        bucket.count = len(retained)
                        self.straddle_drops += 1
                else:
                    self._buckets.pop(start)

        drained = self._tracker.apply_settlement(message.settled_sequence)
        for seq in drained:
            live = self._buffered.pop(seq, None)
            if live is None or seq <= message.settled_sequence:
                continue
            self.last_applied_sequence = max(self.last_applied_sequence, seq)
            self._fold_into_bucket(seq, live)
            if live.kind is MovementKind.CONSUMPTION:
                self._add_consumption(live.event_time_ms, -live.signed_delta)

        return self._snapshot(store_id, ingredient_id, as_of)

    # -- projection ------------------------------------------------------
    # settled O: settled_quantity + 남아있는 모든 bucket의 delta_sum 합
    #            (apply_settlement이 cutoff 이하 bucket을 이미 제거함)
    # settled X: provisional_remaining_quantity + 그 시퀀스 이후 delta
    #            (provisional은 최신 contiguous라 보통 이후 delta는 없음)

    def current_quantity_projection(self) -> Decimal | None:
        if self.settlement_version > 0:
            live_delta = sum(
                (b.delta_sum for b in self._buckets.values()), start=_ZERO
            )
            return self.settled_quantity + live_delta
        if self.provisional_remaining_quantity is not None:
            live_delta = sum(
                (
                    b.delta_sum
                    for b in self._buckets.values()
                    if b.min_sequence > self.provisional_remaining_sequence
                ),
                start=_ZERO,
            )
            return self.provisional_remaining_quantity + live_delta
        return None

    def quantity_basis(self) -> str:
        if self.settlement_version > 0:
            return "settled"
        if self.provisional_remaining_quantity is not None:
            return "provisional"
        return "none"

    def recent_consumption_quantity_1h(self) -> Decimal:
        floor_ms = self._latest_event_ms - CONSUMPTION_WINDOW_MS
        total = sum(
            (
                magnitude
                for start, magnitude in self._consumption_ring.items()
                if start + BUCKET_MS > floor_ms
            ),
            start=_ZERO,
        )
        return total if total > _ZERO else _ZERO

    def _snapshot(
        self, store_id: str, ingredient_id: str, as_of: datetime
    ) -> InventoryStateRecord:
        return InventoryStateRecord(
            store_id=store_id,
            ingredient_id=ingredient_id,
            current_quantity_projection=self.current_quantity_projection(),
            quantity_basis=self.quantity_basis(),
            unit=self.unit or "",
            recent_consumption_quantity_1h=self.recent_consumption_quantity_1h(),
            last_applied_sequence=self.last_applied_sequence,
            settled_sequence=self.settled_sequence,
            settled_quantity=self.settled_quantity,
            settlement_version=self.settlement_version,
            provisional_updated_at=as_of,
            last_receipt_at=self.last_receipt_at,
        )

    # -- 리포팅 -----------------------------------------------------

    @property
    def unresolved_gap_count(self) -> int:
        return self._tracker.unresolved_gap_count

    @property
    def max_seen_sequence(self) -> int:
        return self._tracker.max_seen_sequence

    @property
    def last_contiguous_sequence(self) -> int:
        return self._tracker.last_contiguous_sequence

    def bucket_count(self) -> int:
        return len(self._buckets)
