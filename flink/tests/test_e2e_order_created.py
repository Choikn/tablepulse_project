"""수직 슬라이스 end-to-end 파이프라인 테스트.

``RealtimePipeline`` 이 배선한 실제 오퍼레이터 객체(``main`` 이 PyFlink에 다시
얹는 것과 같은 배선)를 in-memory sink로 구동한다. TRE-27 수직 슬라이스
(``order_created`` -> serving projection, 중복 -> 이중 집계 없음)와 inventory
경로의 settlement 완료 기준을 커버한다.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from conftest import read_jsonl

from tablepulse_realtime.pipeline import RealtimePipeline
from tablepulse_realtime.sinks.collecting import CollectingSink


class Clock:
    """guard를 결정론적으로 만들기 위한, 엄격히 증가하는 processing-time 시계."""

    def __init__(self) -> None:
        self._now = datetime(2026, 9, 3, 3, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        self._now += timedelta(seconds=1)
        return self._now


def _bytes(record: dict) -> bytes:
    return json.dumps(record, separators=(",", ":")).encode()


def _new_pipeline() -> tuple[RealtimePipeline, CollectingSink]:
    sink = CollectingSink()
    return RealtimePipeline(sink=sink, clock=Clock()), sink


def _movement(seq: int, event_id: str, consumed: str = "10.00") -> dict:
    return {
        "schema_version": "1.0",
        "event_id": event_id,
        "event_type": "inventory_consumed",
        "domain": "restaurant",
        "source": "backend",
        "occurred_at": "2026-09-03T12:00:00+09:00",
        "run_id": "run-1",
        "data": {
            "store_id": "STORE-001",
            "order_id": "ord-x",
            "ingredient_id": "ING-001",
            "consumed_quantity": consumed,
            "unit": "g",
            "remaining_quantity": "0.00",
            "inventory_sequence": seq,
        },
        "ingested_at": "2026-09-03T03:00:01.000000Z",
    }


def _settlement(version: int, sequence: int, quantity: str) -> dict:
    return {
        "message_type": "inventory_settlement",
        "store_id": "STORE-001",
        "ingredient_id": "ING-001",
        "settled_sequence": sequence,
        "settled_quantity": quantity,
        "settlement_version": version,
        "settled_at": "2026-09-03T01:00:00Z",
    }


def test_order_created_reaches_serving_projection() -> None:
    pipe, sink = _new_pipeline()
    [order] = read_jsonl("order_created.valid.jsonl")

    writes = pipe.process_event(_bytes(order))

    assert {w.to_item()["dataset"] for w in writes} == {
        "store_realtime_sales",
        "store_menu_realtime_sales",
    }
    store_row = sink.item("STORE#STORE-001", "SALES")
    assert store_row["today_order_count"] == 1
    assert store_row["today_sales_amount"] == 30000
    assert store_row["recent_order_count_5m"] == 1

    menu_rows = {r["SK"]: r for r in sink.dataset("store_menu_realtime_sales")}
    assert menu_rows["MENU#MENU-001"]["today_quantity_sold"] == 2
    assert menu_rows["MENU#MENU-007"]["today_sales_amount"] == 12000


def test_duplicate_order_is_not_counted_twice() -> None:
    pipe, sink = _new_pipeline()
    [order] = read_jsonl("order_created.valid.jsonl")

    pipe.process_event(_bytes(order))
    second = pipe.process_event(_bytes(order))

    assert second == []
    assert pipe.duplicate_count == 1
    store_row = sink.item("STORE#STORE-001", "SALES")
    assert store_row["today_order_count"] == 1  # 변화 없음


def test_purchase_order_reaches_serving_projection_once() -> None:
    pipe, sink = _new_pipeline()
    [purchase_order] = read_jsonl("purchase_order_created.valid.jsonl")
    first = pipe.process_event(_bytes(purchase_order))
    second = pipe.process_event(_bytes(purchase_order))

    assert len(first) == 1
    assert second == []
    row = sink.item("STORE#STORE-001", "PO#po-001")
    assert row["dataset"] == "purchase_order_realtime_state"
    assert row["purchase_order_sequence"] == 1
    assert row["ordered_quantity"] == Decimal("5000.00")


def test_invalid_event_does_not_touch_serving_tables() -> None:
    pipe, sink = _new_pipeline()
    bad = next(
        c for c in read_jsonl("events.invalid.jsonl") if c["name"] == "wrong_domain"
    )

    writes = pipe.process_event(_bytes(bad["payload"]))

    assert writes == []
    assert sink.items == {}


def test_inventory_and_settlement_end_to_end() -> None:
    pipe, sink = _new_pipeline()
    inv_key = ("STORE#STORE-001", "INGREDIENT#ING-001")

    pipe.process_settlement(_bytes(_settlement(1, 40, "5000.00")))
    for seq, consumed in ((41, "150.00"), (42, "150.00"), (43, "100.00")):
        pipe.process_event(_bytes(_movement(seq, f"evt-{seq}", consumed)))

    inv = sink.item(*inv_key)
    assert inv["current_quantity_projection"] == Decimal("4600.00")
    assert inv["last_applied_sequence"] == 43
    assert inv["settled_sequence"] == 40

    # 더 새로운 settlement가 live delta를 base로 접어 넣고 bucket을 버린다.
    # settlement 값은 inventory_realtime_state 아이템 안에 embed됨 (별도 아이템 없음).
    pipe.process_settlement(_bytes(_settlement(2, 43, "4600.00")))
    inv = sink.item(*inv_key)
    assert inv["settled_sequence"] == 43
    assert inv["settlement_version"] == 2
    assert inv["current_quantity_projection"] == Decimal("4600.00")

    # 오래된 settlement version은 end-to-end로 무시된다
    assert pipe.process_settlement(_bytes(_settlement(1, 99, "0.00"))) == []
    inv = sink.item(*inv_key)
    assert inv["current_quantity_projection"] == Decimal("4600.00")


def test_reconciliation_window_invariant_holds_end_to_end() -> None:
    pipe, sink = _new_pipeline()
    ingested_ms = int(
        datetime.fromisoformat("2026-09-03T03:00:01.000000Z").timestamp() * 1000
    )

    pipe.process_event(_bytes(_movement(1, "e1")))
    pipe.process_event(_bytes(_movement(2, "e2")))
    pipe.process_event(_bytes(_movement(2, "e2")))  # 중복
    bad = _movement(3, "e3")
    bad["data"]["consumed_quantity"] = "not-a-number"  # contract reject 유발
    pipe.process_event(_bytes(bad))

    write = pipe.close_reconciliation_window("STORE-001", "ING-001", ingested_ms)
    item = write.to_item()
    assert item["accepted_count"] == 2
    assert item["duplicate_count"] == 1
    assert item["contract_reject_count"] == 1
    assert item["raw_source_count"] == 4
    assert item["raw_source_count"] == item["accounted_count"]
    assert item["accounted_count"] == (
        item["parse_reject_count"]
        + item["contract_reject_count"]
        + item["duplicate_count"]
        + item["accepted_count"]
    )
