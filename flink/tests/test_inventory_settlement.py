"""완료 기준 테스트: settled base + live delta, 오래된 version, bucket 정리."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from tablepulse_realtime.inventory import InventoryProjector, MovementKind
from tablepulse_realtime.settlement import SettlementMessage

T0_MS = 1_700_000_000_000
BASE_AT = datetime(2026, 9, 3, 3, 0, 0, tzinfo=UTC)


def _as_of(offset_s: int = 0) -> datetime:
    return BASE_AT + timedelta(seconds=offset_s)


def _settlement(version: int, sequence: int, quantity: str) -> SettlementMessage:
    return SettlementMessage(
        store_id="STORE-001",
        ingredient_id="ING-001",
        settled_sequence=sequence,
        settled_quantity=Decimal(quantity),
        settlement_version=version,
        settled_at=BASE_AT,
    )


def _consume(
    proj: InventoryProjector,
    seq: int,
    qty: str,
    *,
    ms: int,
    offset_s: int = 0,
    remaining: str | None = None,
):
    return proj.apply_event(
        store_id="STORE-001",
        ingredient_id="ING-001",
        kind=MovementKind.CONSUMPTION,
        sequence=seq,
        consumed_or_received_quantity=Decimal(qty),
        remaining_quantity=Decimal(remaining) if remaining is not None else None,
        occurred_at=_as_of(offset_s),
        event_time_ms=ms,
        unit="g",
        as_of=_as_of(offset_s),
    )


def _receive(
    proj: InventoryProjector, seq: int, qty: str, *, ms: int, offset_s: int = 0
):
    return proj.apply_event(
        store_id="STORE-001",
        ingredient_id="ING-001",
        kind=MovementKind.RECEIPT,
        sequence=seq,
        consumed_or_received_quantity=Decimal(qty),
        occurred_at=_as_of(offset_s),
        event_time_ms=ms,
        unit="g",
        as_of=_as_of(offset_s),
    )


def test_current_quantity_is_settled_base_plus_post_cutoff_live_delta() -> None:
    proj = InventoryProjector()
    proj.apply_settlement(
        _settlement(version=1, sequence=40, quantity="5000.00"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )

    r1 = _consume(proj, 41, "150.00", ms=T0_MS)
    r2 = _consume(proj, 42, "150.00", ms=T0_MS + 1000)

    assert r1.current_quantity_projection == Decimal("4850.00")
    assert r2.current_quantity_projection == Decimal("4700.00")
    assert r2.last_applied_sequence == 42
    assert r2.settled_sequence == 40
    assert r2.settlement_version == 1


def test_stale_settlement_version_is_ignored() -> None:
    proj = InventoryProjector()
    proj.apply_settlement(
        _settlement(version=7, sequence=45, quantity="4600.00"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )
    _consume(proj, 46, "100.00", ms=T0_MS)
    before = proj.current_quantity_projection()

    ignored = proj.apply_settlement(
        _settlement(version=3, sequence=44, quantity="0.00"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(60),
    )

    assert ignored is None
    assert proj.settlement_version == 7
    assert proj.settled_sequence == 45
    assert proj.current_quantity_projection() == before


def test_stale_cutoff_is_ignored_even_when_revision_is_higher() -> None:
    proj = InventoryProjector()
    proj.apply_settlement(
        _settlement(version=2, sequence=100, quantity="50"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )
    _consume(proj, 101, "3", ms=T0_MS)
    before = proj.current_quantity_projection()

    ignored = proj.apply_settlement(
        _settlement(version=99, sequence=90, quantity="999"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(1),
    )

    assert ignored is None
    assert proj.settled_sequence == 100
    assert proj.settlement_version == 2
    assert proj.current_quantity_projection() == before


def test_newer_cutoff_advances_even_when_revision_is_lower() -> None:
    proj = InventoryProjector()
    proj.apply_settlement(
        _settlement(version=9, sequence=100, quantity="50"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )
    _consume(proj, 101, "3", ms=T0_MS)
    _consume(proj, 102, "2", ms=T0_MS + 1000)
    _receive(proj, 103, "10", ms=T0_MS + 2000)
    assert proj.current_quantity_projection() == Decimal("55")

    snap = proj.apply_settlement(
        _settlement(version=1, sequence=102, quantity="45"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(1),
    )

    assert snap is not None
    assert snap.settled_sequence == 102
    assert snap.settlement_version == 1
    # seq 101/102 are absorbed; only seq 103 (+10) remains as live tail.
    assert snap.current_quantity_projection == Decimal("55")


def test_same_cutoff_higher_revision_replaces_base() -> None:
    proj = InventoryProjector()
    proj.apply_settlement(
        _settlement(version=1, sequence=100, quantity="50"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )
    snap = proj.apply_settlement(
        _settlement(version=2, sequence=100, quantity="52"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(1),
    )
    assert snap is not None
    assert snap.settled_quantity == Decimal("52")
    assert snap.settlement_version == 2


def test_same_cutoff_lower_revision_is_ignored() -> None:
    proj = InventoryProjector()
    proj.apply_settlement(
        _settlement(version=2, sequence=100, quantity="52"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )
    ignored = proj.apply_settlement(
        _settlement(version=1, sequence=100, quantity="50"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(1),
    )
    assert ignored is None
    assert proj.settled_quantity == Decimal("52")


def test_settlement_after_live_tail_preserves_post_cutoff_delta() -> None:
    proj = InventoryProjector()
    _consume(proj, 101, "3", ms=T0_MS)
    _consume(proj, 102, "2", ms=T0_MS + 1000)
    _receive(proj, 103, "10", ms=T0_MS + 2000)

    snap = proj.apply_settlement(
        _settlement(version=1, sequence=100, quantity="50"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )

    assert snap is not None
    assert snap.current_quantity_projection == Decimal("55")
    assert snap.settled_sequence == 100


def test_settled_buckets_are_dropped_and_base_advances() -> None:
    proj = InventoryProjector()
    proj.apply_settlement(
        _settlement(version=1, sequence=40, quantity="5000.00"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )
    for i, seq in enumerate((41, 42, 43, 44, 45)):
        _consume(proj, seq, "100.00", ms=T0_MS + i * 1000)
    assert proj.bucket_count() >= 1
    assert proj.current_quantity_projection() == Decimal("4500.00")

    snap = proj.apply_settlement(
        _settlement(version=2, sequence=45, quantity="4500.00"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(120),
    )

    assert proj.bucket_count() == 0  # 완료된 bucket 제거됨
    assert snap.current_quantity_projection == Decimal("4500.00")
    assert snap.settled_sequence == 45
    assert snap.settlement_version == 2

    # 이후로는 미정산 tail만 기여한다
    r = _consume(proj, 46, "100.00", ms=T0_MS + 10_000)
    assert r.current_quantity_projection == Decimal("4400.00")


def test_out_of_order_event_waits_for_the_gap_then_drains() -> None:
    proj = InventoryProjector()
    proj.apply_settlement(
        _settlement(version=1, sequence=40, quantity="5000.00"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )
    _consume(proj, 41, "100.00", ms=T0_MS)

    held = _consume(proj, 43, "100.00", ms=T0_MS + 2000)  # 42에 gap
    assert held is None
    assert proj.current_quantity_projection() == Decimal("4900.00")
    assert proj.unresolved_gap_count == 1

    drained = _consume(proj, 42, "100.00", ms=T0_MS + 1000)
    assert drained is not None
    assert drained.current_quantity_projection == Decimal("4700.00")
    assert drained.last_applied_sequence == 43
    assert proj.unresolved_gap_count == 0


def test_receipt_updates_last_receipt_at_but_not_consumption_rate() -> None:
    proj = InventoryProjector()
    proj.apply_settlement(
        _settlement(version=1, sequence=40, quantity="1000.00"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )
    _consume(proj, 41, "60.00", ms=T0_MS)
    snap = _receive(proj, 42, "500.00", ms=T0_MS + 1000, offset_s=30)

    assert snap.current_quantity_projection == Decimal("1440.00")  # 1000 - 60 + 500
    assert snap.last_receipt_at == _as_of(30)
    # rate는 입고 500이 아니라 소비 60을 반영한다
    assert snap.recent_consumption_quantity_1h == Decimal("60.00")


def test_consumption_rate_is_rolling_hour_and_non_negative() -> None:
    proj = InventoryProjector()  # cold start, settlement 없음, remaining_quantity 없음
    _consume(proj, 1, "100.00", ms=T0_MS)
    assert proj.recent_consumption_quantity_1h() == Decimal("100.00")

    # 90분 뒤 -> 첫 bucket이 1시간 윈도우 밖으로 빠짐
    snap = _consume(proj, 2, "40.00", ms=T0_MS + 90 * 60_000)
    assert snap.recent_consumption_quantity_1h == Decimal("40.00")
    # base(settlement/remaining_quantity)가 전혀 없으면 상대 delta가 아니라 None
    assert snap.current_quantity_projection is None
    assert snap.quantity_basis == "none"


def test_provisional_anchor_from_event_remaining_quantity() -> None:
    proj = InventoryProjector()  # settlement 없음
    snap = _consume(proj, 1, "30", ms=T0_MS, remaining="470")
    # 이벤트가 실어온 백엔드 스냅샷을 절대 앵커로 채택
    assert snap.current_quantity_projection == Decimal("470")
    assert snap.quantity_basis == "provisional"

    snap = _consume(proj, 2, "20", ms=T0_MS + 60_000, remaining="450")
    assert snap.current_quantity_projection == Decimal("450")  # 최신 앵커로 전진

    # settlement이 오면 provisional을 이긴다
    snap = proj.apply_settlement(
        _settlement(1, 2, "600"),
        store_id="STORE-001",
        ingredient_id="ING-001",
        as_of=_as_of(),
    )
    assert snap.quantity_basis == "settled"
    assert snap.current_quantity_projection == Decimal("600")
