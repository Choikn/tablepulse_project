"""로컬에서 데이터 흐름을 눈으로 보는 데모.

    cd flink
    uv run python scripts/show_flow.py

테스트가 검증하는 것과 같은 로직(오퍼레이터 + RealtimePipeline)을 실제 값으로 돌려
입력 → 출력 변환을 출력한다. AWS/클러스터 불필요.
"""

from __future__ import annotations

import json
import pathlib
from datetime import UTC, datetime, timedelta

from tablepulse_realtime.pipeline import RealtimePipeline
from tablepulse_realtime.sinks.collecting import CollectingSink
from tablepulse_realtime.wire import WireEvent, WireReject, parse_record

FX = pathlib.Path(__file__).resolve().parent.parent / "tests" / "fixtures"


def rule(txt: str = "", ch: str = "─") -> None:
    print(f"\n{ch * 4} {txt} ".ljust(90, ch) if txt else ch * 90)


def as_bytes(record: dict) -> bytes:
    return json.dumps(record, separators=(",", ":")).encode()


def one(name: str) -> dict:
    lines = FX.joinpath(name).read_text(encoding="utf-8").splitlines()
    return json.loads(next(x for x in lines if x.strip()))


# ─────────────────────────────────────────────────────────────────────────────
rule("1. wire 파싱 : Kinesis JSON  →  WireEvent / WireReject", "═")

for fx in (
    "order_created.valid.jsonl",
    "inventory_consumed.valid.jsonl",
    "inventory_received.valid.jsonl",
    "purchase_order_created.valid.jsonl",
):
    ev = parse_record(as_bytes(one(fx)))
    assert isinstance(ev, WireEvent)
    head = dict(list(ev.data.items())[:3])
    kinds = [type(v).__name__ for v in head.values()]
    print(f"  {fx:34} → WireEvent({ev.event_type})")
    print(f"       occurred_at={ev.occurred_at.isoformat()}")
    print(f"       ingested_at={ev.ingested_at}")
    print(f"       data 앞부분={head}  (타입 {kinds})")

print()
_invalid_lines = FX.joinpath("events.invalid.jsonl").read_text(encoding="utf-8")
for case in (json.loads(x) for x in _invalid_lines.splitlines() if x.strip()):
    payload = case["payload"]
    raw = payload if isinstance(payload, str) else as_bytes(payload)
    res = parse_record(raw)
    assert isinstance(res, WireReject)
    print(f"  {case['name']:26} → WireReject({res.reason.value:8}) {res.message}")


# ─────────────────────────────────────────────────────────────────────────────
rule("2. order_created  →  DynamoDB projection write", "═")


class Clock:
    def __init__(self) -> None:
        self.t = datetime(2026, 9, 3, 3, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        self.t += timedelta(seconds=1)
        return self.t


sink = CollectingSink()
pipe = RealtimePipeline(sink=sink, clock=Clock())

order = one("order_created.valid.jsonl")
print(f"  IN  order_created: store={order['data']['store_id']} "
      f"items={[(i['menu_id'], i['quantity']) for i in order['data']['items']]} "
      f"total={order['data']['total_amount']}")
writes = pipe.process_event(as_bytes(order))
print(f"  OUT {len(writes)}건의 ProjectionWrite:")
for w in writes:
    item = w.to_item()
    attrs = {k: v for k, v in item.items() if k not in ("PK", "SK", "dataset")}
    print(f"       PK={w.pk:18} SK={w.sk:16} dataset={item['dataset']}")
    print(f"          {attrs}")

print("\n  같은 주문 재투입(중복):")
again = pipe.process_event(as_bytes(order))
row = sink.item("STORE#STORE-001", "SALES")
print(f"       반환 write 수={len(again)}")
print(f"       today_order_count={row['today_order_count']} (그대로)")


# ─────────────────────────────────────────────────────────────────────────────
rule("3. settlement + 소비  →  current_quantity_projection 재계산", "═")

sink2 = CollectingSink()
pipe2 = RealtimePipeline(sink=sink2, clock=Clock())


def settlement(version: int, seq: int, qty: str) -> dict:
    return {
        "message_type": "inventory_settlement",
        "store_id": "STORE-001", "ingredient_id": "ING-001",
        "settled_sequence": seq, "settled_quantity": qty,
        "settlement_version": version, "settled_at": "2026-09-03T02:00:00Z",
        "reconciliation_run_id": "recon-demo",
    }


def consume(seq: int, qty: str) -> dict:
    return {
        "schema_version": "1.0", "event_id": f"evt-{seq}",
        "event_type": "inventory_consumed", "domain": "restaurant",
        "source": "backend", "occurred_at": "2026-09-03T12:00:00+09:00",
        "run_id": "r1",
        "data": {
            "store_id": "STORE-001", "order_id": "o1", "ingredient_id": "ING-001",
            "consumed_quantity": qty, "unit": "g", "remaining_quantity": "0.00",
            "inventory_sequence": seq,
        },
        "ingested_at": "2026-09-03T03:00:01.000000Z",
    }


def show_inv() -> None:
    it = sink2.item("STORE#STORE-001", "INGREDIENT#ING-001")
    print(
        f"       → current_quantity_projection={it['current_quantity_projection']}"
        f"  settled_seq={it['settled_sequence']}"
        f"  settlement_version={it['settlement_version']}"
        f"  last_applied_seq={it['last_applied_sequence']}"
    )


print("  settlement v1: seq=40, quantity=5000")
pipe2.process_settlement(as_bytes(settlement(1, 40, "5000.00")))
for seq, q in ((41, "150.00"), (42, "150.00"), (43, "100.00")):
    pipe2.process_event(as_bytes(consume(seq, q)))
    print(f"  소비 seq={seq}  -{q}")
    show_inv()

print("\n  settlement v2: seq=43, quantity=4600  (live delta가 base로 접힘)")
pipe2.process_settlement(as_bytes(settlement(2, 43, "4600.00")))
show_inv()

print("\n  오래된 settlement v1 재투입:")
ignored = pipe2.process_settlement(as_bytes(settlement(1, 99, "0.00")))
print(f"       반환 write 수={len(ignored)} (무시됨)")
show_inv()

rule("", "═")
print(" 끝.  각 항목은 tests/ 의 해당 테스트가 자동 검증하는 것과 동일한 로직입니다.")
