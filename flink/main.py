"""Managed Service for Apache Flink 진입점.

두 Kinesis source를 ``tablepulse_realtime`` 의 오퍼레이터 클래스에 배선한다.
비자명한 로직은 전부 그 클래스들에 있고 ``tests/`` 의 클러스터 없는 테스트가
검증한다. 이 모듈은 얇은 PyFlink 어댑터(keyed state <-> 오퍼레이터 객체, 타이머,
sink)다.

로컬 실행: ``uv run --extra flink python main.py`` (classpath에 JRE와 Kinesis
connector jar 필요). MSF에서는 설정된 진입점이다.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime

from pyflink.common import Types
from pyflink.common.time import Time
from pyflink.datastream import (
    KeyedCoProcessFunction,
    KeyedProcessFunction,
    ProcessFunction,
    RuntimeContext,
    StreamExecutionEnvironment,
)
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor

from tablepulse_realtime.config import Config

# ⚠️ Types.PICKLED_BYTE_ARRAY() 는 py4j Java 객체(_thread.RLock 포함)라 모듈 전역에
# 두면 cloudpickle이 UDF를 직렬화할 때 끌고 가서 "cannot pickle _thread.RLock"로
# 죽는다. 반드시 build_job 지역변수 / open() 안에서만 생성한다.
from tablepulse_realtime.inventory import InventoryProjector, MovementKind
from tablepulse_realtime.projections import (
    ProjectionWrite,
    inventory_state_write,
    purchase_order_state_write,
    store_menu_sales_write,
    store_sales_write,
)
from tablepulse_realtime.purchase_orders import PurchaseOrderProjector
from tablepulse_realtime.reconciliation import (
    WINDOW_MS,
    ReconciliationAccumulator,
    RecordOutcome,
)
from tablepulse_realtime.sales import StoreMenuSalesAggregator, StoreSalesAggregator
from tablepulse_realtime.sequence import SequenceTracker
from tablepulse_realtime.settlement import parse_settlement_record
from tablepulse_realtime.sinks.dynamodb import DynamoDbProjectionSink
from tablepulse_realtime.sources import events_stream, settlement_stream
from tablepulse_realtime.wire import RejectReason, WireEvent, WireReject, parse_record

_MOVEMENT_KIND = {
    "inventory_consumed": MovementKind.CONSUMPTION,
    "inventory_received": MovementKind.RECEIPT,
}


def _epoch_ms(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def _now() -> datetime:
    return datetime.now(UTC)


# --- 파싱 / 라우팅 --------------------------------------------------------


class ParseEvents(ProcessFunction):
    """원시 문자열 -> tag 붙은 dict. contract/parse reject는 side output으로."""

    def process_element(self, value, ctx):  # noqa: ANN001
        parsed = parse_record(value)
        if isinstance(parsed, WireReject):
            yield {"tag": "reject", "reject": parsed}
            return
        yield {"tag": parsed.event_type, "event": parsed}


# --- event_id dedup ------------------------------------------------------

# Outbox 전달은 at-least-once라 같은 event_id가 두 번 이상 도착한다
# (`tablepulse_realtime.dedup` docstring 참고 — pipeline.py 는 이미 이 stage가 있는데
# main.py 그래프엔 빠져 있어 재전달이 이중 집계됐다). event_id 로 keyed된 stage에서
# state TTL 붙은 ValueState[bool] 로 첫 도착만 통과시킨다. 중복도 버리지 않고
# `record["duplicate"]` 로 태깅해 흘려보낸다 — reconciliation 윈도우가
# accounted_count = ... + duplicate_count + accepted 로 세야 하기 때문.
_DEDUP_TTL_HOURS = 26  # 영업일(+슬랙) 동안의 재전달을 커버


def _dedup_key(record):  # noqa: ANN001
    if "event" in record:
        return record["event"].event_id
    return "__reject__"  # reject 는 dedup 안 함 (recon 이 따로 카운트)


class DedupEvents(KeyedProcessFunction):
    """event_id 별 첫 도착만 duplicate=False, 재도착은 duplicate=True 로 태깅."""

    def open(self, ctx: RuntimeContext) -> None:
        descriptor = ValueStateDescriptor("dedup_seen", Types.BOOLEAN())
        descriptor.enable_time_to_live(
            StateTtlConfig.new_builder(Time.hours(_DEDUP_TTL_HOURS))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .set_state_visibility(
                StateTtlConfig.StateVisibility.NeverReturnExpired
            )
            .build()
        )
        self._seen = ctx.get_state(descriptor)

    def process_element(self, record, ctx):  # noqa: ANN001
        if "event" not in record:  # reject 는 그대로 통과
            record["duplicate"] = False
            yield record
            return
        if self._seen.value():
            record["duplicate"] = True
        else:
            self._seen.update(True)
            record["duplicate"] = False
        yield record


# --- inventory + settlement -------------------------------------------------


class InventoryCoProcess(KeyedCoProcessFunction):
    def __init__(self, config: Config) -> None:
        self._config = config
        self._state: ValueStateDescriptor | None = None

    def open(self, ctx: RuntimeContext) -> None:
        self._state = ctx.get_state(
            ValueStateDescriptor("inventory_projector", Types.PICKLED_BYTE_ARRAY())
        )

    def _projector(self) -> InventoryProjector:
        current = self._state.value()
        if current is None:
            current = InventoryProjector(
                grace_ms=self._config.sequence_gap_grace_ms
            )
        return current

    def process_element1(self, record, ctx):  # noqa: ANN001 - 이벤트
        event: WireEvent = record["event"]
        projector = self._projector()
        kind = _MOVEMENT_KIND[event.event_type]
        qty_field = (
            "consumed_quantity"
            if kind is MovementKind.CONSUMPTION
            else "received_quantity"
        )
        result = projector.apply_event(
            store_id=str(event.data["store_id"]),
            ingredient_id=str(event.data["ingredient_id"]),
            kind=kind,
            sequence=int(event.data["inventory_sequence"]),
            consumed_or_received_quantity=event.data[qty_field],
            occurred_at=event.occurred_at,
            event_time_ms=_epoch_ms(event.occurred_at),
            unit=str(event.data["unit"]),
            as_of=_now(),
            remaining_quantity=event.data.get("remaining_quantity"),
        )
        self._state.update(projector)
        if result is not None:
            yield inventory_state_write(result)


    def process_element2(self, raw, ctx):
        message = parse_settlement_record(raw)
        if isinstance(message, WireReject):
            return
        projector = self._projector()
        result = projector.apply_settlement(
            message,
            store_id=message.store_id,
            ingredient_id=message.ingredient_id,
            as_of=_now(),
        )
        self._state.update(projector)
        if result is not None:
            yield inventory_state_write(result)


class PurchaseOrderProcess(KeyedProcessFunction):
    def __init__(self, config: Config) -> None:
        self._config = config

    def open(self, ctx: RuntimeContext) -> None:
        self._state = ctx.get_state(
            ValueStateDescriptor("purchase_order_projector", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, record, ctx):  # noqa: ANN001
        event: WireEvent = record["event"]
        data = event.data
        projector = self._state.value() or PurchaseOrderProjector()
        result = projector.apply_event(
            store_id=str(data["store_id"]),
            purchase_order_id=str(data["purchase_order_id"]),
            supplier_id=str(data["supplier_id"]),
            ingredient_id=str(data["ingredient_id"]),
            ordered_quantity=data["ordered_quantity"],
            unit=str(data["unit"]),
            expected_at=data["expected_at"],
            sequence=int(data["purchase_order_sequence"]),
            as_of=_now(),
        )
        self._state.update(projector)
        if result is not None:
            yield purchase_order_state_write(result)

# --- 매출(sales) --------------------------------------------------------


class StoreSalesProcess(KeyedProcessFunction):
    def __init__(self, config: Config) -> None:
        self._config = config

    def open(self, ctx: RuntimeContext) -> None:
        self._state = ctx.get_state(
            ValueStateDescriptor("store_sales", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, record, ctx):  # noqa: ANN001
        event: WireEvent = record["event"]
        agg = self._state.value() or StoreSalesAggregator(
            store_timezone=self._config.store_timezone
        )
        write = store_sales_write(
            agg.apply_order(
                store_id=str(event.data["store_id"]),
                event_time_ms=_epoch_ms(event.occurred_at),
                occurred_at=event.occurred_at,
                total_amount=int(event.data["total_amount"]),
                as_of=_now(),
            )
        )
        self._state.update(agg)
        yield write


class MenuSalesProcess(KeyedProcessFunction):
    def __init__(self, config: Config) -> None:
        self._config = config

    def open(self, ctx: RuntimeContext) -> None:
        self._state = ctx.get_state(
            ValueStateDescriptor("menu_sales", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, item, ctx):  # noqa: ANN001
        agg = self._state.value() or StoreMenuSalesAggregator(
            store_timezone=self._config.store_timezone
        )
        write = store_menu_sales_write(
            agg.apply_item(
                store_id=item["store_id"],
                menu_id=item["menu_id"],
                order_id=item["order_id"],
                quantity=item["quantity"],
                unit_price=item["unit_price"],
                occurred_at=item["occurred_at"],
                as_of=_now(),
            )
        )
        self._state.update(agg)
        yield write


def _explode_items(record):  # noqa: ANN001
    event: WireEvent = record["event"]
    for line in event.data["items"]:
        yield {
            "store_id": str(event.data["store_id"]),
            "order_id": str(event.data["order_id"]),
            "menu_id": str(line["menu_id"]),
            "quantity": int(line["quantity"]),
            "unit_price": int(line["unit_price"]),
            "occurred_at": event.occurred_at,
        }


# --- reconciliation 윈도우 ----------------------------------------------


_GRACE_MS = 300_000  # Firehose류 지연을 감안해 닫힌 ingest 윈도우 뒤로 더 대기


class ReconProcess(KeyedProcessFunction):
    """inventory 스트림 결과를 ``ingested_at`` 5분 윈도우로 집계한다.

    ``(store_id, ingredient_id)`` 로 keyed. 이미 보고 있는 movement 이벤트로 자체
    ``SequenceTracker`` 를 채우므로 frontier 필드(``max_seen_sequence`` /
    ``last_contiguous_sequence`` / ``unresolved_gap_count``)는 누적된다. 윈도우가
    닫히고 grace 한 번 뒤 processing-time 타이머가 발화해 flush한다.
    """

    def __init__(self, config: Config) -> None:
        self._config = config

    def open(self, ctx: RuntimeContext) -> None:
        pickled = Types.PICKLED_BYTE_ARRAY()
        self._acc = ctx.get_state(ValueStateDescriptor("recon_acc", pickled))
        self._tracker = ctx.get_state(
            ValueStateDescriptor("recon_tracker", Types.PICKLED_BYTE_ARRAY())
        )
        self._open_windows = ctx.get_state(
            ValueStateDescriptor("recon_open_windows", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, record, ctx):  # noqa: ANN001
        store_id, ingredient_id = _recon_key_fields(record)
        acc = self._acc.value() or ReconciliationAccumulator(store_id, ingredient_id)
        tracker = self._tracker.value() or SequenceTracker(
            grace_ms=self._config.sequence_gap_grace_ms
        )
        open_windows: set[int] = self._open_windows.value() or set()

        outcome, ingested_ms, sequence = _classify(record)
        # ingested_at을 못 읽는 레코드(outcome은 있음)도 센다 — orphan으로 모았다가
        # 다음에 닫히는 윈도우에 흡수한다. reconciliation 숫자에서 증발하지 않음.
        start = acc.observe(ingested_ms, outcome)
        if start is not None and start not in open_windows:
            open_windows.add(start)
            ctx.timer_service().register_processing_time_timer(
                ctx.timer_service().current_processing_time()
                + WINDOW_MS
                + _GRACE_MS
            )
        if sequence is not None:
            tracker.observe(sequence, ingested_ms or 0, payload=sequence)

        self._acc.update(acc)
        self._tracker.update(tracker)
        self._open_windows.update(open_windows)

    def on_timer(self, timestamp, ctx):  # noqa: ANN001
        acc = self._acc.value()
        open_windows: set[int] = self._open_windows.value() or set()
        if acc is None or not open_windows:
            return
        tracker = self._tracker.value() or SequenceTracker()
        start = min(open_windows)
        open_windows.discard(start)
        yield acc.close_window_write(
            start,
            max_seen_sequence=tracker.max_seen_sequence,
            last_contiguous_sequence=tracker.last_contiguous_sequence,
            unresolved_gap_count=tracker.unresolved_gap_count,
            ttl_seconds=self._config.recon_window_ttl_seconds,
        )
        self._acc.update(acc)
        self._open_windows.update(open_windows)


def _recon_key_fields(record) -> tuple[str, str]:  # noqa: ANN001
    if "event" in record:
        data = record["event"].data
        return str(data["store_id"]), str(data["ingredient_id"])
    reject: WireReject = record["reject"]
    try:
        data = json.loads(reject.raw).get("data", {})
    except (ValueError, TypeError, AttributeError):
        return ("unknown", "unknown")
    return (
        str(data.get("store_id", "unknown")),
        str(data.get("ingredient_id", "unknown")),
    )


def _classify(record):  # noqa: ANN001
    """반환: (outcome, ingested_at_ms | None, inventory_sequence | None)."""
    if "reject" in record:
        reject: WireReject = record["reject"]
        outcome = (
            RecordOutcome.PARSE_REJECT
            if reject.reason is RejectReason.PARSE
            else RecordOutcome.CONTRACT_REJECT
        )
        try:
            ingested = json.loads(reject.raw)["ingested_at"]
            ingested_ms = _epoch_ms(datetime.fromisoformat(ingested))
        except (ValueError, TypeError, KeyError):
            ingested_ms = None
        return outcome, ingested_ms, None
    event: WireEvent = record["event"]
    ingested = event.ingested_at or event.occurred_at
    if record.get("duplicate"):
        return RecordOutcome.DUPLICATE, _epoch_ms(ingested), None
    sequence = event.data.get("inventory_sequence")
    return RecordOutcome.ACCEPTED, _epoch_ms(ingested), sequence


# --- sink ----------------------------------------------------------------


class DynamoDbSink(ProcessFunction):
    def __init__(self, config: Config) -> None:
        self._config = config

    def open(self, ctx: RuntimeContext) -> None:
        self._sink = DynamoDbProjectionSink(
            self._config.table_name,
            region_name=self._config.region,
        )

    def process_element(self, write: ProjectionWrite, ctx):  # noqa: ANN001
        self._sink.apply(write)


# --- job 그래프 ---------------------------------------------------------


# MSF는 번들 zip을 풀고 그 디렉터리를 *진입점 프로세스*의 sys.path에만 올린다.
# keyed process / map UDF는 별도 Python worker(Beam SDK harness) 프로세스에서
# cloudpickle로 역직렬화되는데, 그 프로세스는 이 sys.path를 물려받지 않아
# `import tablepulse_realtime` 이 ModuleNotFoundError로 죽고 job이 무한 재시작한다.
# add_python_file() 로 번들 루트를 worker sys.path에 올려 해결한다.


def _register_bundle_python_files(env: StreamExecutionEnvironment) -> None:
    artifact_dir = os.path.dirname(os.path.realpath(__file__))
    # 로컬 실행(`python main.py`)은 패키지를 venv에서 가져오고 tablepulse_realtime/ 가
    # main.py 옆에 없으므로 아무것도 등록하지 않는다.
    if not os.path.isdir(os.path.join(artifact_dir, "tablepulse_realtime")):
        return
    # add_python_file() 은 넘긴 경로 *그 자체* 를 worker PYTHONPATH 에 올린다.
    # 패키지 디렉터리(tablepulse_realtime/)를 하나씩 넘기면 sys.path 가 패키지 *안쪽* 을
    # 가리켜 `import tablepulse_realtime` 이 ModuleNotFoundError 로 죽는다. 번들 루트를
    # 통째로 넘기면 sys.path 가 tablepulse_realtime/ · restaurant_contract/ · boto3/ ...
    # 를 담은 디렉터리가 되어 전부 정상 import 된다.
    env.add_python_file(artifact_dir)


def build_job(env: StreamExecutionEnvironment, config: Config) -> None:
    _register_bundle_python_files(env)
    env.enable_checkpointing(config.checkpoint_interval_ms)
    env.set_parallelism(config.parallelism)

    pickled = Types.PICKLED_BYTE_ARRAY()  # 지역 변수 — 모듈 전역 금지 (위 주석 참고)
    movement_types = ("inventory_consumed", "inventory_received")

    parsed = events_stream(env, config).process(ParseEvents(), output_type=pickled)
    settlements = settlement_stream(env, config)

    # event_id dedup: 재전달을 태깅한다. 아래 projection 필터는 중복을 버리고,
    # reconciliation 은 중복도 세어야 하므로 inventory_relevant 는 유지한다.
    deduped = parsed.key_by(_dedup_key).process(
        DedupEvents(), output_type=pickled
    )
    deduped = deduped.name("event-dedup").uid("tablepulse.dedup.v1")

    movements = deduped.filter(
        lambda r: r["tag"] in movement_types and not r["duplicate"]
    )
    orders = deduped.filter(
        lambda r: r["tag"] == "order_created" and not r["duplicate"]
    )
    purchase_orders = deduped.filter(
        lambda r: r["tag"] == "purchase_order_created" and not r["duplicate"]
    )
    inventory_relevant = deduped.filter(
        lambda r: r["tag"] in movement_types or r["tag"] == "reject"
    )

    inventory_writes = (
        movements.connect(settlements)
        .key_by(_recon_key_fields, _settlement_key)
        .process(InventoryCoProcess(config), output_type=pickled)
        .name("inventory-projector")
        .uid("tablepulse.inventory-projector.v1")
    )

    store_sales_writes = orders.key_by(
        lambda r: str(r["event"].data["store_id"])
    ).process(StoreSalesProcess(config), output_type=pickled).name("store-sales").uid(
        "tablepulse.store-sales.v1"
    )

    menu_sales_writes = (
        orders.flat_map(_explode_items, output_type=pickled)
        .key_by(lambda i: (i["store_id"], i["menu_id"]))
        .process(MenuSalesProcess(config), output_type=pickled)
        .name("menu-sales")
        .uid("tablepulse.menu-sales.v1")
    )

    purchase_order_writes = purchase_orders.key_by(
        lambda r: str(r["event"].data["purchase_order_id"])
    ).process(PurchaseOrderProcess(config), output_type=pickled).name(
        "purchase-order-projector"
    ).uid("tablepulse.purchase-order-projector.v1")

    recon_writes = inventory_relevant.key_by(_recon_key_fields).process(
        ReconProcess(config), output_type=pickled
    ).name("reconciliation").uid("tablepulse.reconciliation.v1")

    (
        inventory_writes.union(
            store_sales_writes,
            menu_sales_writes,
            purchase_order_writes,
            recon_writes,
        )
        .process(DynamoDbSink(config))
        .name("dynamodb-projection-sink")
    )


def _settlement_key(raw: str) -> tuple[str, str]:
    message = parse_settlement_record(raw)
    if isinstance(message, WireReject):
        return ("unknown", "unknown")
    return (message.store_id, message.ingredient_id)


def main() -> None:
    config = Config.from_runtime()
    env = StreamExecutionEnvironment.get_execution_environment()
    build_job(env, config)
    env.execute("tablepulse-realtime")


if __name__ == "__main__":
    main()
