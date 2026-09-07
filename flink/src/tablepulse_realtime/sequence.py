"""keyed 스트림별 비즈니스 시퀀스 연속성.

scope는 호출자가 정한다: inventory 스트림은 ``(store_id, ingredient_id)``
(``inventory_sequence``), PO 스트림은 ``purchase_order_id``
(``purchase_order_sequence``). 전송 순서는 신뢰하지 않고 비즈니스 시퀀스만 본다.

tracker는 contiguous frontier(`last_contiguous_sequence`)를 유지하고, 그보다 앞선
순서 뒤바뀐 도착을 버퍼링하며, 설정 가능한 grace가 지나면 누락 시퀀스를
GAP_PENDING → CONFIRMED_GAP 으로 승격한다. 늦게 온 이벤트를 버리지 않는다:
누락 시퀀스가 결국 도착하면 frontier가 앞으로 drain된다(self-healing). settlement
역시 :meth:`apply_settlement` 로 frontier를 앞으로 밀 수 있다.

콜드스타트: keyed state가 빈 채로(savepoint 복원 없이, 또는 처음 보는 키) 이미
진행 중인 비즈니스 스트림에 합류하면 첫 시퀀스는 1이 아니다. 오퍼레이터 합류
이전 시퀀스는 realtime projection의 책임이 아니므로(authoritative 이력은
Bronze/Silver, projection은 재생성 가능) 처음 관측한 시퀀스의 직전을 frontier로
채택하고 거기서부터 연속성을 추적한다.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum

DEFAULT_GAP_GRACE_MS = 120_000


class GapStatus(StrEnum):
    PENDING = "gap_pending"
    CONFIRMED = "confirmed_gap"


@dataclass(frozen=True, slots=True)
class ObserveResult:
    """시퀀스 번호 하나를 tracker에 넣은 결과."""

    duplicate: bool
    newly_contiguous: tuple[int, ...]  # 이제 projection이 적용해도 되는 시퀀스들
    buffered: bool  # gap이 채워지길 기다리며 frontier 위에 보류됨


@dataclass(slots=True)
class SequenceTracker:
    grace_ms: int = DEFAULT_GAP_GRACE_MS
    max_seen_sequence: int = 0
    last_contiguous_sequence: int = 0
    # sequence -> 버퍼된 이벤트에 함께 실린 payload (내용은 tracker에 불투명)
    _pending: dict[int, object] = field(default_factory=dict)
    # 누락 sequence -> (first_seen_ms, status)
    _gaps: dict[int, tuple[int, GapStatus]] = field(default_factory=dict)

    # -- 관측 -----------------------------------------------------------

    def observe(
        self, sequence: int, event_time_ms: int, payload: object = None
    ) -> ObserveResult:
        if sequence <= 0:
            raise ValueError("sequence must be positive")

        # 콜드스타트 baseline 채택: 아직 아무것도 관측/정산하지 않은 tracker가
        # 첫 시퀀스를 보면 그 직전을 frontier로 삼는다. 첫 시퀀스가 1이면
        # (진짜 스트림 시작) 변화 없음.
        if (
            self.max_seen_sequence == 0
            and self.last_contiguous_sequence == 0
            and not self._pending
        ):
            self.last_contiguous_sequence = sequence - 1

        if sequence <= self.last_contiguous_sequence or sequence in self._pending:
            return ObserveResult(True, (), False)

        self.max_seen_sequence = max(self.max_seen_sequence, sequence)

        if sequence == self.last_contiguous_sequence + 1:
            drained = self._advance_from(sequence, payload)
            return ObserveResult(False, drained, False)

        # 기대하던 다음 시퀀스보다 앞섬 -> 버퍼링하고 gap을 연다
        self._pending[sequence] = payload
        for missing in range(self.last_contiguous_sequence + 1, sequence):
            if missing not in self._pending and missing not in self._gaps:
                self._gaps[missing] = (event_time_ms, GapStatus.PENDING)
        return ObserveResult(False, (), True)

    def _advance_from(self, start: int, first_payload: object) -> tuple[int, ...]:
        drained: list[int] = [start]
        self.last_contiguous_sequence = start
        self._gaps.pop(start, None)
        nxt = start + 1
        while nxt in self._pending:
            self._pending.pop(nxt)
            self._gaps.pop(nxt, None)
            self.last_contiguous_sequence = nxt
            drained.append(nxt)
            nxt += 1
        return tuple(drained)

    # -- gap 노화 ----------------------------------------------------------

    def age_gaps(self, now_ms: int) -> tuple[int, ...]:
        """grace가 지난 PENDING gap을 CONFIRMED로 승격한다.

        이번에 손실 확정된 시퀀스들을 반환한다.
        """
        confirmed: list[int] = []
        for missing, (first_seen, status) in list(self._gaps.items()):
            if status is GapStatus.PENDING and now_ms - first_seen >= self.grace_ms:
                self._gaps[missing] = (first_seen, GapStatus.CONFIRMED)
                confirmed.append(missing)
        return tuple(sorted(confirmed))

    # -- settlement --------------------------------------------------------

    def apply_settlement(self, settled_sequence: int) -> tuple[int, ...]:
        """frontier를 settlement cutoff까지 fast-forward한다.

        ``settled_sequence`` 이하는 모두 authoritative하므로 그 구간의 pending/gap
        기록을 버리고, contiguous해진 것을 drain한다.
        """
        if settled_sequence <= self.last_contiguous_sequence:
            return ()
        self.last_contiguous_sequence = settled_sequence
        self.max_seen_sequence = max(self.max_seen_sequence, settled_sequence)
        for seq in [s for s in self._pending if s <= settled_sequence]:
            self._pending.pop(seq)
        for seq in [s for s in self._gaps if s <= settled_sequence]:
            self._gaps.pop(seq)
        nxt = settled_sequence + 1
        drained: list[int] = []
        while nxt in self._pending:
            self._pending.pop(nxt)
            self._gaps.pop(nxt, None)
            self.last_contiguous_sequence = nxt
            drained.append(nxt)
            nxt += 1
        return tuple(drained)

    # -- 리포팅 -------------------------------------------------------

    @property
    def unresolved_gap_count(self) -> int:
        if self.max_seen_sequence <= self.last_contiguous_sequence:
            return 0
        expected = range(self.last_contiguous_sequence + 1, self.max_seen_sequence + 1)
        return sum(1 for seq in expected if seq not in self._pending)

    @property
    def has_confirmed_gap(self) -> bool:
        return any(
            status is GapStatus.CONFIRMED for _, status in self._gaps.values()
        )

    def pending_sequences(self) -> tuple[int, ...]:
        return tuple(sorted(self._pending))
