"""TRE-26 Silver ETL Lambda.

두 Bronze input을 이벤트 타입별로 훑어서
docs/data-processing/02-bronze-to-silver.md 매핑 규칙대로 5개 Silver
Iceberg Fact 테이블에 반영한다.

* ``realtime_date`` (기본): target_date(YYYY-MM-DD)의 Realtime Bronze
  (bronze/event_type=<type>/source=realtime/year=Y/month=M/day=D/hour=*/*)
* ``historical_run``: 완료된 Historical run 전체
  (bronze/historical/run_id=<run_id>/event_type=<type>/*)

target_date는 Realtime 모드에서만 optional이다. 수동 실행(StartExecution
--input)은 명시적으로 넘기고, EventBridge Scheduler가 자동 실행할 때는
안 넘기거나 null로 넘긴다 - 이 경우 KST 기준 "오늘" 날짜를 기본값으로
쓴다(_default_target_date 참고). Historical 모드는 historical_run_id를
반드시 받아야 하며, 해당 run의 _SUCCESS marker가 없으면 처리하지 않는다.

팀 확정: 하루 2회(KST 15시/22시, infra/modules/batch의
schedule_expression 참고) 같은 "오늘" 날짜를 다시 스캔하는 구조다.
날짜를 "어제"가 아니라 "오늘"로 고정한 이유: Bronze엔 실행 시점까지
실제로 도착한 이벤트만 존재하기 때문에, 이른 실행(15시)은 자연스럽게
점심 세션분만 읽고 늦은 실행(22시)은 점심+저녁 전체를 다시 읽게 된다.
이미 처리된 점심분은 upsert가 "변경 없음"으로 판정해서(processed_at
최초 고정 정책, 위 참고) 조용히 스킵되고, 15시 실행 시점에 아직
Firehose 버퍼링 지연으로 Bronze에 안 들어온 점심 이벤트가 있어도
22시 실행이 "오늘" 전체를 다시 훑기 때문에 유실되지 않는다. hour
단위로 명시적으로 잘라 읽는 로직은 의도적으로 만들지 않았다 - 그렇게
하면 이 안전망이 사라진다.

이벤트 타입 -> Fact 테이블 매핑
  order_created            -> fact_order (1행) + fact_order_item (N행)
  inventory_consumed       -> fact_inventory_movement (movement_type=CONSUMPTION)
  inventory_received       -> fact_inventory_movement (movement_type=RECEIPT)
                               + fact_receipt
  purchase_order_created   -> fact_purchase_order

Idempotency: 별도 ledger(DynamoDB 등) 없이, 각 Fact 테이블 schema에
identifier_field_ids가 지정돼 있고 pyiceberg의 Table.upsert()를 쓴다.
테이블별 key(= 아래 JOIN_COLS)는 event_id가 아니라 문서(02-bronze-to-
silver.md)에 정의된 Grain을 따른다: fact_order는 order_id, fact_order_item은
order_id+menu_id, fact_purchase_order는 purchase_order_id,
fact_inventory_movement/fact_receipt는 event_id. order_id/purchase_order_id
처럼 event_id가 아닌 key를 쓰는 테이블은, 같은 order_id/purchase_order_id를
다른 event_id가 다시 주장하면(중복 제출/오류 이벤트 등) 새 행을 만드는 대신
기존 행을 덮어쓴다 - 이게 의도한 grain(1 row = 1 order/1 purchase order)을
지키는 대가다. 이런 충돌을 조용히 덮어쓰지 않고 별도로 탐지/기록해야
하는지는 아직 미정(TRE-26 논의 진행 중).
같은 event가 다시 들어와도(재실행 등) upsert가 내용을 비교해서 신규는
insert, 변경 없는 행은 무시하기 때문에 이 Lambda를 같은 target_date로
여러 번 실행해도 안전하다(infra/stacks/application-batch/silver_tables.tf
상단 주석 참고).

processed_at(Silver 최초 처리 시각) 정책: 매 실행마다 새로 찍지 않고
"최초 고정"으로 둔다. join_cols 기준으로 이미 Iceberg에 존재하는 행이면
그 행의 기존 processed_at을 그대로 재사용하고, 신규 행에만 이번 실행
시각을 쓴다(_lookup_existing_processed_at 참고). Replay/Backfill로 같은
target_date를 다시 돌려도 business 내용이 안 바뀐 행은 upsert에서
"변경 없음"으로 판정돼 불필요한 Parquet 파일/스냅샷이 쌓이지 않는다.

Iceberg 쓰기는 pyiceberg + Glue Catalog로 처리한다(Athena/SQL transform
아님 - v2 아키텍처 결정). quantity/amount decimal 필드는 Bronze에
문자열로 실려오므로 Decimal로 파싱해서 decimal128(18, 4)로 쓴다.

결함 레코드 처리: Iceberg는 Event Contract validator가 아니라서 이
Batch transform이 명시적으로 검증해야 한다(TRE-26 원칙). 필수 필드가
빠졌거나 JSON 자체가 깨진 레코드를 만나면 그 레코드 하나만 스킵하고
CloudWatch Logs에 남긴 뒤 나머지는 계속 처리한다 - 결함 레코드 하나가
그날 전체 배치를 막지 않는다(_MALFORMED_RECORD_ERRORS,
_read_bronze_prefix, handler 참고).
"""

from __future__ import annotations

import json
import os
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import boto3
import pyarrow as pa
from botocore.exceptions import ClientError
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import And, EqualTo, In
from rebuild_artifacts import (
    CandidateWriter,
    delete_candidate_files,
    iter_candidate_rows,
    read_manifest,
    temp_validation_path,
    unique_key,
    utc_now_text,
    write_manifest,
)
from subset_replacement import HISTORICAL_SOURCE, publish_subset

import ops_log

LAKE_BUCKET = os.environ["LAKE_BUCKET_NAME"]
GLUE_DATABASE_NAME = os.environ["GLUE_DATABASE_NAME"]

EVENT_TYPES = (
    "order_created",
    "inventory_consumed",
    "inventory_received",
    "purchase_order_created",
)

# Full Historical run replay can contain thousands of Fact identities. A single
# Iceberg ``IN (...)`` expression of that size is slower and less reliable than
# one projected table scan. Daily Realtime batches remain on the selective
# predicate path below.
EXISTING_LOOKUP_FILTER_KEY_LIMIT = 1_000

INPUT_MODE_REALTIME_DATE = "realtime_date"
INPUT_MODE_HISTORICAL_RUN = "historical_run"
INPUT_MODE_HISTORICAL_REBUILD = "historical_rebuild"

REBUILD_PHASES = (
    "prepare",
    "build_candidate",
    "validate_candidate",
    "capture_snapshots",
    "publish_fact_order",
    "publish_fact_order_item",
    "publish_fact_inventory_movement",
    "publish_fact_purchase_order",
    "publish_fact_receipt",
    "verify_publish",
    "rollback_published",
    "mark_failed",
)
REBUILD_FACT_ORDER = (
    "fact_order",
    "fact_order_item",
    "fact_inventory_movement",
    "fact_purchase_order",
    "fact_receipt",
)
REBUILD_MAX_COMMIT_RETRIES = 2

# 한국은 DST가 없어서 고정 UTC+9 offset으로 충분하다(zoneinfo/tzdata
# 의존성을 새로 추가하지 않기 위해 일부러 이렇게 함).
KST = timezone(timedelta(hours=9))

s3 = boto3.client("s3")


@dataclass(frozen=True, slots=True)
class BronzeInput:
    """Silver ETL이 처리할 Bronze 범위.

    input identity(target_date 또는 historical_run_id)는 processing_run_id와
    분리한다. 전자는 재처리 범위, 후자는 해당 transform 실행의 lineage다.
    """

    input_mode: str
    processing_run_id: str
    target_date: str | None = None
    historical_run_id: str | None = None


@dataclass(frozen=True, slots=True)
class HistoricalRebuildRequest:
    """A one-off Historical subset replacement; not a logical data release."""

    historical_run_id: str
    replace_historical_run_id: str
    processing_run_id: str
    transform_version: str


def _default_target_date() -> str:
    """event에 target_date가 없을 때(EventBridge Scheduler 자동 실행)
    KST 기준 "오늘" 날짜를 기본값으로 쓴다("어제"가 아님 - 위 모듈
    docstring의 하루 2회 스캔 설명 참고)."""
    return datetime.now(KST).date().isoformat()


# Iceberg 테이블 쪽 컬럼이 전부 required(NOT NULL)로 정의돼 있어서(예외:
# fact_inventory_movement의 order_id/purchase_order_id만 optional), pyiceberg의
# upsert() 스키마 호환성 체크를 통과하려면 PyArrow 필드도 nullable=False로
# 명시해야 한다. pa.schema([(name, type), ...]) 축약형은 기본이 nullable=True라
# "required vs optional" 불일치로 거부당한다 - 반드시 pa.field(...)로 만든다.
def _f(name: str, type_: pa.DataType, nullable: bool = False) -> pa.Field:
    return pa.field(name, type_, nullable=nullable)


_LINEAGE_FIELDS = [
    _f("event_id", pa.string()),
    _f("source", pa.string()),
    _f("run_id", pa.string()),
    _f("event_schema_version", pa.string()),
    _f("ingested_at", pa.timestamp("us", tz="UTC")),
    _f("processed_at", pa.timestamp("us", tz="UTC")),
    _f("processing_run_id", pa.string()),
]

FACT_SCHEMAS: dict[str, pa.Schema] = {
    "fact_order": pa.schema(
        [
            _f("order_id", pa.string()),
            _f("store_id", pa.string()),
            _f("total_amount", pa.int64()),
            _f("occurred_at", pa.timestamp("us", tz="UTC")),
            *_LINEAGE_FIELDS,
        ]
    ),
    "fact_order_item": pa.schema(
        [
            _f("order_id", pa.string()),
            _f("store_id", pa.string()),
            _f("menu_id", pa.string()),
            _f("quantity", pa.int64()),
            _f("unit_price", pa.int64()),
            _f("occurred_at", pa.timestamp("us", tz="UTC")),
            *_LINEAGE_FIELDS,
        ]
    ),
    "fact_inventory_movement": pa.schema(
        [
            _f("event_id", pa.string()),
            _f("store_id", pa.string()),
            _f("ingredient_id", pa.string()),
            _f("inventory_sequence", pa.int64()),
            _f("movement_type", pa.string()),
            _f("quantity_delta", pa.decimal128(18, 4)),
            _f("remaining_quantity", pa.decimal128(18, 4)),
            _f("unit", pa.string()),
            _f("order_id", pa.string(), nullable=True),
            _f("purchase_order_id", pa.string(), nullable=True),
            _f("occurred_at", pa.timestamp("us", tz="UTC")),
            _f("source", pa.string()),
            _f("run_id", pa.string()),
            _f("event_schema_version", pa.string()),
            _f("ingested_at", pa.timestamp("us", tz="UTC")),
            _f("processed_at", pa.timestamp("us", tz="UTC")),
            _f("processing_run_id", pa.string()),
        ]
    ),
    "fact_purchase_order": pa.schema(
        [
            _f("purchase_order_id", pa.string()),
            _f("store_id", pa.string()),
            _f("supplier_id", pa.string()),
            _f("ingredient_id", pa.string()),
            _f("ordered_quantity", pa.decimal128(18, 4)),
            _f("unit", pa.string()),
            _f("expected_at", pa.timestamp("us", tz="UTC")),
            _f("purchase_order_sequence", pa.int64()),
            _f("occurred_at", pa.timestamp("us", tz="UTC")),
            *_LINEAGE_FIELDS,
        ]
    ),
    "fact_receipt": pa.schema(
        [
            _f("event_id", pa.string()),
            _f("purchase_order_id", pa.string()),
            _f("store_id", pa.string()),
            _f("supplier_id", pa.string()),
            _f("ingredient_id", pa.string()),
            _f("received_quantity", pa.decimal128(18, 4)),
            _f("unit", pa.string()),
            _f("remaining_quantity", pa.decimal128(18, 4)),
            _f("inventory_sequence", pa.int64()),
            _f("purchase_order_sequence", pa.int64()),
            _f("occurred_at", pa.timestamp("us", tz="UTC")),
            _f("source", pa.string()),
            _f("run_id", pa.string()),
            _f("event_schema_version", pa.string()),
            _f("ingested_at", pa.timestamp("us", tz="UTC")),
            _f("processed_at", pa.timestamp("us", tz="UTC")),
            _f("processing_run_id", pa.string()),
        ]
    ),
}

# fact_order_item은 event_id 1건당 N행(fan-out)이라 event_id만으로는
# Iceberg upsert의 키가 될 수 없다. Contract가 한 주문 안에 동일 menu_id
# 중복을 막아주기 때문에 (order_id, menu_id)를 키로 쓴다.
#
# silver_tables.tf의 schema에도 identifier_field_ids를 지정해뒀지만,
# AWS Glue의 Iceberg CreateTable/UpdateTable API가 이 필드를 metadata.json에
# 반영하는 동작이 불안정한 것으로 확인돼서(같은 방식으로 5개 테이블에
# 동일하게 적용해도 성공/실패가 테이블마다 다르고, 심지어 에러 없이
# 조용히 반영이 안 되는 경우도 있었음 - S3의 실제 .metadata.json으로
# 직접 확인함), upsert() 호출 시 join_cols를 명시적으로 넘겨서 Glue의
# 이 동작에 기능적으로 의존하지 않게 한다.
# 테이블별 upsert key. event_id가 아니라 각 테이블의 문서화된 Grain을
# 따른다(02-bronze-to-silver.md, infra/stacks/application-batch/
# silver_tables.tf의 identifier_field_ids와 반드시 일치해야 함).
# fact_order/fact_purchase_order는 원래 event_id였다가, 같은 order_id/
# purchase_order_id를 다른 event_id가 주장할 때 중복 행이 생기는 문제가
# 발견돼 각 테이블 자신의 Grain(order_id/purchase_order_id)으로 바꿨다.
JOIN_COLS: dict[str, list[str]] = {
    "fact_order": ["order_id"],
    "fact_order_item": ["order_id", "menu_id"],
    "fact_inventory_movement": ["event_id"],
    "fact_purchase_order": ["purchase_order_id"],
    "fact_receipt": ["event_id"],
}

# 필수 필드 누락(KeyError), 잘못된 타입(TypeError), 파싱 불가능한 값
# (ValueError - 예: 잘못된 timestamp 문자열, InvalidOperation - 잘못된
# decimal 문자열) 등 "레코드가 contract를 안 지키는" 상황만 잡는다.
# boto3/네트워크 오류 같은 진짜 버그/장애는 그대로 전파돼서 배치
# 실행 자체를 FAILED로 만들어야 한다 - 여기서 조용히 삼키면 안 된다.
_MALFORMED_RECORD_ERRORS = (KeyError, ValueError, TypeError, InvalidOperation)


def _lookup_existing_processed_at(
    iceberg_table, join_cols: list[str], keys: set[tuple]
) -> dict[tuple, datetime]:
    """processed_at "최초 고정" 정책을 위해, 이번 배치에 포함된 키들 중
    Iceberg에 이미 존재하는 행의 processed_at을 미리 조회한다. 조회된
    키는 이번 실행의 새 시각 대신 기존 값을 그대로 유지하고, 조회에
    없는(=신규) 키만 이번 실행 시각을 쓰게 된다.

    join_cols가 여러 개(fact_order_item의 order_id+menu_id)인 경우
    Iceberg가 tuple IN 필터를 지원하지 않아서, 컬럼별로 In(...)을 걸어
    조합 전체(cross-product)를 넉넉히 읽어온 뒤 Python에서 실제 키
    조합으로 다시 필터링한다. 배치 규모가 작은 지금 단계에서는 이 정도
    overscan은 문제되지 않는다.
    """
    if not keys:
        return {}

    selected_fields = (*join_cols, "processed_at")
    if len(keys) > EXISTING_LOOKUP_FILTER_KEY_LIMIT:
        # Historical replay: avoid generating an oversized expression such as
        # `event_id IN (<tens of thousands of values>)`. This scan projects
        # only identity + processed_at and filters the replay set in Python.
        arrow_table = iceberg_table.scan(selected_fields=selected_fields).to_arrow()
    else:
        value_sets: list[set] = [set() for _ in join_cols]
        for key in keys:
            for i, value in enumerate(key):
                value_sets[i].add(value)

        filters = [In(col, value_sets[i]) for i, col in enumerate(join_cols)]
        row_filter = filters[0]
        for extra_filter in filters[1:]:
            row_filter = And(row_filter, extra_filter)
        arrow_table = iceberg_table.scan(
            row_filter=row_filter, selected_fields=selected_fields
        ).to_arrow()

    columns = {col: arrow_table.column(col).to_pylist() for col in selected_fields}
    existing: dict[tuple, datetime] = {}
    for i in range(arrow_table.num_rows):
        row_key = tuple(columns[col][i] for col in join_cols)
        if row_key in keys:
            existing[row_key] = columns["processed_at"][i]
    return existing


def handler(event, context):
    """TRE-32: log exactly one ops_processing_run row per invocation, then
    dispatch to the real work. Every path below -- success or exception --
    must produce a row, since diagnosing failures is the whole point of this
    log; see ops_log.py's module docstring for the reasoning.
    """
    started_at = utc_now_text()
    request_id = getattr(context, "aws_request_id", None) or "unknown"
    safe_event = event if isinstance(event, dict) else {}
    operation = safe_event.get("operation")
    phase = operation if operation in REBUILD_PHASES else "daily"
    processing_run_id = _best_effort_processing_run_id(safe_event, phase, context)

    try:
        if phase == "daily":
            result = _run_daily_batch(event, context)
        else:
            result = _handle_rebuild(safe_event, context)
    except Exception as exc:
        ops_log.log_processing_run_event(
            LAKE_BUCKET,
            processing_run_id=processing_run_id,
            phase=phase,
            status="FAILED",
            started_at=started_at,
            request_id=request_id,
            error=repr(exc),
        )
        raise

    processing_run_id = result.get("processing_run_id", processing_run_id)
    ops_log.log_processing_run_event(
        LAKE_BUCKET,
        processing_run_id=processing_run_id,
        phase=phase,
        status="SUCCEEDED",
        started_at=started_at,
        request_id=request_id,
        input_mode=result.get("input_mode"),
        target_date=result.get("target_date"),
        historical_run_id=result.get("historical_run_id"),
        execution_id=safe_event.get("execution_id"),
        counts=result,
    )
    return result


def _best_effort_processing_run_id(safe_event: dict, phase: str, context) -> str:
    """Same fallback order _resolve_bronze_input/_resolve_rebuild_request use,
    but this must never raise -- a malformed request still needs a row in the
    ops log, ideally one that still names the run it belongs to.
    """
    if phase == "daily":
        payload = safe_event.get("input", safe_event)
        payload = payload if isinstance(payload, dict) else {}
        candidate = payload.get("processing_run_id") or safe_event.get("execution_id")
    else:
        payload = safe_event.get("request", safe_event)
        payload = payload if isinstance(payload, dict) else {}
        candidate = payload.get("processing_run_id")

    if isinstance(candidate, str) and candidate:
        return candidate
    return getattr(context, "aws_request_id", None) or "unknown"


def _bronze_sources(bronze_input: BronzeInput) -> dict[str, tuple[str, ...]]:
    """TRE-32 follow-up: run-level Bronze->Silver lineage. Records exactly
    which Bronze prefixes fed this run, per event_type. Deliberately prefix-
    level (bounded by len(EVENT_TYPES)) rather than per-event_id (unbounded --
    would blow up ops_processing_run row size for large batches). Combined
    with read_counts this still answers "which Bronze data produced this
    Silver output"; finer-grained per-event_id lineage already lives on every
    Fact row (see _map_record's `lineage` dict: event_id + processing_run_id +
    ingested_at) for anyone who needs that grain.
    """
    return {event_type: _bronze_prefixes(bronze_input, event_type) for event_type in EVENT_TYPES}


def _run_daily_batch(event, context):
    bronze_input = _resolve_bronze_input(event, context)
    processed_at = datetime.now(timezone.utc)

    rows_by_table: dict[str, list[dict]] = {name: [] for name in FACT_SCHEMAS}
    read_counts: dict[str, int] = {}
    skipped_counts: dict[str, int] = {}
    bronze_sources = _bronze_sources(bronze_input)

    for event_type in EVENT_TYPES:
        count = 0
        skipped = 0
        for key, record in _read_bronze_prefixes(bronze_sources[event_type]):
            try:
                _map_record(
                    event_type,
                    record,
                    bronze_input.processing_run_id,
                    processed_at,
                    rows_by_table,
                )
            except _MALFORMED_RECORD_ERRORS as exc:
                skipped += 1
                print(
                    f"[SKIP] malformed {event_type} record "
                    f"event_id={record.get('event_id', '<unknown>')} "
                    f"key={key} error={exc!r}"
                )
                continue
            count += 1
        read_counts[event_type] = count
        if skipped:
            skipped_counts[event_type] = skipped

    mapped_counts = {table_name: len(rows) for table_name, rows in rows_by_table.items()}
    deduped_counts: dict[str, int] = {}
    written = {}
    if any(rows_by_table.values()):
        catalog = load_catalog("glue", type="glue")
        for table_name, rows in rows_by_table.items():
            if not rows:
                continue
            join_cols = JOIN_COLS[table_name]
            rows = _dedupe_rows(rows, join_cols)
            deduped_counts[table_name] = len(rows)
            iceberg_table = catalog.load_table(f"{GLUE_DATABASE_NAME}.{table_name}")

            keys = {tuple(row[col] for col in join_cols) for row in rows}
            existing_processed_at = _lookup_existing_processed_at(
                iceberg_table, join_cols, keys
            )
            for row in rows:
                key = tuple(row[col] for col in join_cols)
                if key in existing_processed_at:
                    row["processed_at"] = existing_processed_at[key]

            pa_table = pa.Table.from_pylist(rows, schema=FACT_SCHEMAS[table_name])
            result = iceberg_table.upsert(pa_table, join_cols=join_cols)
            written[table_name] = {
                "rows_read": len(rows),
                "rows_inserted": result.rows_inserted,
                "rows_updated": result.rows_updated,
            }

    return {
        "input_mode": bronze_input.input_mode,
        "target_date": bronze_input.target_date,
        "historical_run_id": bronze_input.historical_run_id,
        "processing_run_id": bronze_input.processing_run_id,
        "bronze_sources": bronze_sources,
        "read_counts": read_counts,
        "skipped_counts": skipped_counts,
        "mapped_counts": mapped_counts,
        "deduped_counts": deduped_counts,
        "written": written,
    }


def _handle_rebuild(event: dict, context) -> dict:
    """Execute one resumable Historical-subset rebuild phase.

    This handler deliberately keeps the normal ``historical_run`` upsert path
    unchanged.  A rebuild request is different: its candidate is first
    materialized and validated outside every Iceberg snapshot, and only then
    the existing Historical subset is atomically replaced per Fact table.
    """
    operation = event["operation"]
    request = _resolve_rebuild_request(event.get("request", event), context)

    if operation == "prepare":
        _require_historical_success(request.historical_run_id)
        manifest = {
            "processing_run_id": request.processing_run_id,
            "historical_run_id": request.historical_run_id,
            "replace_historical_run_id": request.replace_historical_run_id,
            "transform_version": request.transform_version,
            "status": "PREPARED",
            "started_at": utc_now_text(),
            "completed_at": None,
            "candidate_fact_counts": {},
            "candidate_files": {},
            "validation_result": None,
            "before_snapshot_ids": {},
            "publish_before_snapshot_ids": {},
            "after_snapshot_ids": {},
            "published_facts": [],
            "rollback_status": None,
            "error": None,
        }
        try:
            existing = read_manifest(LAKE_BUCKET, request.processing_run_id)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") not in {"404", "NoSuchKey"}:
                raise
            existing = None
        if existing and existing.get("status") not in {"FAILED", "ROLLED_BACK"}:
            raise ValueError(
                "processing_run_id already has an active or successful rebuild manifest: "
                f"{request.processing_run_id}"
            )
        write_manifest(LAKE_BUCKET, manifest)
        return _rebuild_response(request, manifest)

    manifest = read_manifest(LAKE_BUCKET, request.processing_run_id)
    _assert_manifest_request(manifest, request)

    if operation == "build_candidate":
        _build_rebuild_candidate(request, manifest)
    elif operation == "validate_candidate":
        _validate_rebuild_candidate(request, manifest)
    elif operation == "capture_snapshots":
        _capture_rebuild_snapshots(manifest)
    elif operation.startswith("publish_"):
        _publish_rebuild_fact(request, manifest, operation.removeprefix("publish_"))
    elif operation == "verify_publish":
        _verify_rebuild_publish(request, manifest)
    elif operation == "rollback_published":
        _rollback_rebuild_publish(manifest)
    elif operation == "mark_failed":
        manifest["status"] = "FAILED"
        manifest["completed_at"] = utc_now_text()
        manifest["error"] = event.get("error") or manifest.get("error") or "workflow failed"
        write_manifest(LAKE_BUCKET, manifest)
    else:  # pragma: no cover - REBUILD_PHASES guards this in handler
        raise ValueError(f"unsupported rebuild operation: {operation}")

    return _rebuild_response(request, manifest)


def _resolve_rebuild_request(payload: dict, context) -> HistoricalRebuildRequest:
    if not isinstance(payload, dict):
        raise TypeError("Historical rebuild request must be a JSON object")
    if payload.get("input_mode") not in {None, INPUT_MODE_HISTORICAL_REBUILD}:
        raise ValueError("Historical rebuild requires input_mode=historical_rebuild")

    values = {
        "historical_run_id": payload.get("historical_run_id"),
        "replace_historical_run_id": payload.get("replace_historical_run_id"),
        "processing_run_id": payload.get("processing_run_id")
        or getattr(context, "aws_request_id", None),
        "transform_version": payload.get("transform_version"),
    }
    for name, value in values.items():
        if not isinstance(value, str) or not value or "/" in value or "\\" in value:
            raise ValueError(f"{name} must be a non-empty path-safe string")
    return HistoricalRebuildRequest(**values)


def _assert_manifest_request(manifest: dict, request: HistoricalRebuildRequest) -> None:
    for name in (
        "historical_run_id",
        "replace_historical_run_id",
        "processing_run_id",
        "transform_version",
    ):
        if manifest.get(name) != getattr(request, name):
            raise ValueError(f"manifest {name} does not match rebuild request")


def _rebuild_response(request: HistoricalRebuildRequest, manifest: dict) -> dict:
    return {
        "request": {
            "input_mode": INPUT_MODE_HISTORICAL_REBUILD,
            "historical_run_id": request.historical_run_id,
            "replace_historical_run_id": request.replace_historical_run_id,
            "processing_run_id": request.processing_run_id,
            "transform_version": request.transform_version,
        },
        "rebuild": {
            "processing_run_id": request.processing_run_id,
            "status": manifest["status"],
            "published_facts": manifest.get("published_facts", []),
            "manifest_key": (
                "system/batch-artifacts/silver-rebuild/"
                f"{request.processing_run_id}/manifest.json"
            ),
        },
    }


def _build_rebuild_candidate(request: HistoricalRebuildRequest, manifest: dict) -> None:
    """Map one Historical run into bounded Parquet candidate files.

    The only in-memory mapping collection is the facts produced by *one*
    Event.  Candidate rows are flushed by ``CandidateWriter`` in bounded row
    groups and Event delivery dedup is backed by a temporary SQLite index.
    """
    if manifest["status"] not in {"PREPARED", "BUILDING"}:
        raise ValueError(f"cannot build candidate from manifest status={manifest['status']}")
    manifest["status"] = "BUILDING"
    write_manifest(LAKE_BUCKET, manifest)

    candidate_files: dict[str, list[str]] = {name: [] for name in REBUILD_FACT_ORDER}
    read_counts = {event_type: 0 for event_type in EVENT_TYPES}
    mapped_counts = {name: 0 for name in REBUILD_FACT_ORDER}
    invalid_counts = {event_type: 0 for event_type in EVENT_TYPES}
    writer = CandidateWriter(
        bucket=LAKE_BUCKET,
        processing_run_id=request.processing_run_id,
        schemas=FACT_SCHEMAS,
    )
    database_path = temp_validation_path(f"candidate-events-{request.processing_run_id}")
    database_path.unlink(missing_ok=True)

    try:
        with sqlite3.connect(database_path) as connection:
            connection.execute("CREATE TABLE seen_event (event_id TEXT PRIMARY KEY)")
            processed_at = datetime.now(timezone.utc)
            bronze_input = BronzeInput(
                input_mode=INPUT_MODE_HISTORICAL_RUN,
                historical_run_id=request.historical_run_id,
                processing_run_id=request.processing_run_id,
            )
            for event_type in EVENT_TYPES:
                for key, record in _read_bronze_prefixes(_bronze_prefixes(bronze_input, event_type)):
                    try:
                        event_id = record["event_id"]
                        connection.execute("INSERT INTO seen_event VALUES (?)", (event_id,))
                    except sqlite3.IntegrityError:
                        # At-least-once duplicate delivery is not a second
                        # business event and must not reach any candidate Fact.
                        continue
                    except (_MALFORMED_RECORD_ERRORS, KeyError) as exc:
                        invalid_counts[event_type] += 1
                        print(f"[SKIP] invalid {event_type} key={key} error={exc!r}")
                        continue

                    event_rows = {name: [] for name in REBUILD_FACT_ORDER}
                    try:
                        _map_record(event_type, record, request.processing_run_id, processed_at, event_rows)
                    except _MALFORMED_RECORD_ERRORS as exc:
                        invalid_counts[event_type] += 1
                        print(
                            f"[SKIP] malformed {event_type} "
                            f"event_id={record.get('event_id', '<unknown>')} key={key} error={exc!r}"
                        )
                        continue

                    read_counts[event_type] += 1
                    for fact_name, rows in event_rows.items():
                        for row in rows:
                            writer.append(fact_name, row)
                            mapped_counts[fact_name] += 1
            connection.commit()
        candidate_files = writer.close()
    except Exception:
        delete_candidate_files(candidate_files or writer._files)
        manifest["status"] = "FAILED"
        manifest["error"] = "candidate build failed"
        write_manifest(LAKE_BUCKET, manifest)
        raise
    finally:
        database_path.unlink(missing_ok=True)

    manifest["status"] = "BUILT"
    manifest["candidate_files"] = candidate_files
    manifest["candidate_fact_counts"] = mapped_counts
    manifest["read_counts"] = read_counts
    manifest["invalid_counts"] = invalid_counts
    write_manifest(LAKE_BUCKET, manifest)


def _validate_rebuild_candidate(request: HistoricalRebuildRequest, manifest: dict) -> None:
    if manifest["status"] != "BUILT":
        raise ValueError(f"cannot validate candidate from manifest status={manifest['status']}")

    expected = {
        "fact_order": manifest["read_counts"]["order_created"],
        "fact_order_item": None,
        "fact_inventory_movement": (
            manifest["read_counts"]["inventory_consumed"]
            + manifest["read_counts"]["inventory_received"]
        ),
        "fact_purchase_order": manifest["read_counts"]["purchase_order_created"],
        "fact_receipt": manifest["read_counts"]["inventory_received"],
    }
    candidate_counts: dict[str, int] = {}
    errors: list[str] = []
    db_path = temp_validation_path(f"candidate-validation-{request.processing_run_id}")
    db_path.unlink(missing_ok=True)

    backend_counts: dict[str, int] = {}
    try:
        with sqlite3.connect(db_path) as connection:
            for fact_name in REBUILD_FACT_ORDER:
                connection.execute(f"CREATE TABLE candidate_{fact_name} (key TEXT PRIMARY KEY)")
                count = 0
                for row in iter_candidate_rows(manifest["candidate_files"].get(fact_name, [])):
                    count += 1
                    if row["source"] != HISTORICAL_SOURCE:
                        errors.append(f"{fact_name}: source is not {HISTORICAL_SOURCE}")
                    if row["run_id"] != request.historical_run_id:
                        errors.append(f"{fact_name}: run_id does not match historical_run_id")
                    if row["processing_run_id"] != request.processing_run_id:
                        errors.append(f"{fact_name}: processing_run_id mismatch")
                    if fact_name == "fact_inventory_movement" and row["inventory_sequence"] is None:
                        errors.append("fact_inventory_movement: inventory_sequence is missing")
                    if fact_name in {"fact_purchase_order", "fact_receipt"} and row[
                        "purchase_order_sequence"
                    ] is None:
                        errors.append(f"{fact_name}: purchase_order_sequence is missing")
                    try:
                        connection.execute(
                            f"INSERT INTO candidate_{fact_name} VALUES (?)",
                            (unique_key(tuple(row[column] for column in JOIN_COLS[fact_name])),),
                        )
                    except sqlite3.IntegrityError:
                        errors.append(f"{fact_name}: duplicate Fact business key")
                candidate_counts[fact_name] = count

            if expected["fact_order"] != candidate_counts["fact_order"]:
                errors.append("order_created count != fact_order count")
            if manifest["candidate_fact_counts"]["fact_order_item"] != candidate_counts[
                "fact_order_item"
            ]:
                errors.append("order_created.items count != fact_order_item count")
            for fact_name in ("fact_inventory_movement", "fact_purchase_order", "fact_receipt"):
                if expected[fact_name] != candidate_counts[fact_name]:
                    errors.append(f"Event-to-{fact_name} count mismatch")

            backend_counts = _validate_backend_key_collisions(connection, manifest)
            connection.commit()
    except Exception as exc:
        manifest["validation_result"] = {"passed": False, "errors": [str(exc)]}
        manifest["status"] = "FAILED"
        manifest["error"] = str(exc)
        write_manifest(LAKE_BUCKET, manifest)
        raise
    finally:
        db_path.unlink(missing_ok=True)

    manifest["candidate_fact_counts"] = candidate_counts
    manifest["backend_row_counts_before"] = backend_counts
    manifest["validation_result"] = {"passed": not errors, "errors": errors}
    if errors:
        manifest["status"] = "FAILED"
        manifest["error"] = "; ".join(errors[:10])
        write_manifest(LAKE_BUCKET, manifest)
        raise ValueError(f"Historical candidate validation failed: {manifest['error']}")
    manifest["status"] = "VALIDATED"
    write_manifest(LAKE_BUCKET, manifest)


def _validate_backend_key_collisions(connection: sqlite3.Connection, manifest: dict) -> dict[str, int]:
    """Reject a historical candidate claiming a currently-live Backend key."""
    catalog = load_catalog("glue", type="glue")
    backend_counts: dict[str, int] = {}
    for fact_name in REBUILD_FACT_ORDER:
        table = catalog.load_table(f"{GLUE_DATABASE_NAME}.{fact_name}")
        selected = JOIN_COLS[fact_name]
        backend = table.scan(
            row_filter=EqualTo("source", "backend"), selected_fields=selected
        ).to_arrow()
        backend_counts[fact_name] = backend.num_rows
        for row in backend.to_pylist():
            key = unique_key(tuple(row[column] for column in selected))
            found = connection.execute(
                f"SELECT 1 FROM candidate_{fact_name} WHERE key=?", (key,)
            ).fetchone()
            if found:
                raise ValueError(
                    f"{fact_name}: candidate business key collides with a backend row ({key})"
                )
    return backend_counts


def _capture_rebuild_snapshots(manifest: dict) -> None:
    if manifest["status"] != "VALIDATED":
        raise ValueError(f"cannot capture snapshots from manifest status={manifest['status']}")
    catalog = load_catalog("glue", type="glue")
    manifest["before_snapshot_ids"] = {
        fact_name: _snapshot_id(catalog.load_table(f"{GLUE_DATABASE_NAME}.{fact_name}"))
        for fact_name in REBUILD_FACT_ORDER
    }
    manifest["status"] = "PUBLISHING"
    write_manifest(LAKE_BUCKET, manifest)


def _publish_rebuild_fact(
    request: HistoricalRebuildRequest, manifest: dict, fact_name: str
) -> None:
    if fact_name not in REBUILD_FACT_ORDER:
        raise ValueError(f"unknown rebuild Fact: {fact_name}")
    if manifest["status"] != "PUBLISHING":
        raise ValueError(f"cannot publish from manifest status={manifest['status']}")
    if fact_name in manifest["published_facts"]:
        return
    catalog = load_catalog("glue", type="glue")
    result = publish_subset(
        lambda: catalog.load_table(f"{GLUE_DATABASE_NAME}.{fact_name}"),
        replace_historical_run_id=request.replace_historical_run_id,
        candidate_file_paths=manifest["candidate_files"].get(fact_name, []),
        snapshot_properties={
            "tablepulse.processing_run_id": request.processing_run_id,
            "tablepulse.historical_run_id": request.historical_run_id,
            "tablepulse.replace_historical_run_id": request.replace_historical_run_id,
            "tablepulse.transform_version": request.transform_version,
        },
        max_retries=REBUILD_MAX_COMMIT_RETRIES,
    )
    manifest["publish_before_snapshot_ids"][fact_name] = result.before_snapshot_id
    manifest["after_snapshot_ids"][fact_name] = result.after_snapshot_id
    manifest["published_facts"].append(fact_name)
    write_manifest(LAKE_BUCKET, manifest)


def _verify_rebuild_publish(request: HistoricalRebuildRequest, manifest: dict) -> None:
    if manifest["status"] != "PUBLISHING" or manifest["published_facts"] != list(REBUILD_FACT_ORDER):
        raise ValueError("all five Fact tables must publish before verification")
    catalog = load_catalog("glue", type="glue")
    errors: list[str] = []
    verified_counts: dict[str, int] = {}
    for fact_name in REBUILD_FACT_ORDER:
        table = catalog.load_table(f"{GLUE_DATABASE_NAME}.{fact_name}")
        current = table.scan(
            row_filter=And(
                EqualTo("source", HISTORICAL_SOURCE),
                EqualTo("run_id", request.historical_run_id),
            )
        ).to_arrow()
        verified_counts[fact_name] = current.num_rows
        if current.num_rows != manifest["candidate_fact_counts"][fact_name]:
            errors.append(f"{fact_name}: published historical count does not equal candidate count")
        old = table.scan(
            row_filter=And(
                EqualTo("source", HISTORICAL_SOURCE),
                EqualTo("run_id", request.replace_historical_run_id),
            )
        ).to_arrow().num_rows
        if request.replace_historical_run_id != request.historical_run_id and old:
            errors.append(f"{fact_name}: replaced Historical run remains visible")
        backend_count = table.scan(row_filter=EqualTo("source", "backend")).to_arrow().num_rows
        if backend_count < manifest["backend_row_counts_before"].get(fact_name, 0):
            errors.append(f"{fact_name}: a backend row was lost during Historical publish")
    manifest["verified_fact_counts"] = verified_counts
    if errors:
        manifest["error"] = "; ".join(errors)
        write_manifest(LAKE_BUCKET, manifest)
        raise ValueError(f"Historical publish verification failed: {manifest['error']}")
    manifest["status"] = "GOLD_READY"
    manifest["completed_at"] = utc_now_text()
    write_manifest(LAKE_BUCKET, manifest)


def _rollback_rebuild_publish(manifest: dict) -> None:
    """Best-effort reverse-order rollback to each table's immediate snapshot.

    A snapshot rollback is safe only while the rebuild commit is still the
    table's current snapshot.  If a Backend writer committed afterwards,
    rolling back would erase that writer's row.  In that case this function
    deliberately refuses the rollback and leaves the table gated as FAILED;
    it never trades a partial Historical rebuild for lost live data.
    """
    catalog = load_catalog("glue", type="glue")
    failures: list[str] = []
    for fact_name in reversed(manifest.get("published_facts", [])):
        snapshot_id = manifest.get("publish_before_snapshot_ids", {}).get(fact_name)
        if snapshot_id is None:
            continue
        try:
            table = catalog.load_table(f"{GLUE_DATABASE_NAME}.{fact_name}")
            after_snapshot_id = manifest.get("after_snapshot_ids", {}).get(fact_name)
            if _snapshot_id(table) != after_snapshot_id:
                raise RuntimeError(
                    "refusing snapshot rollback because a later commit exists; "
                    "manual subset compensation is required to preserve it"
                )
            table.manage_snapshots().rollback_to_snapshot(snapshot_id).commit()
        except Exception as exc:  # noqa: BLE001 - preserve all rollback outcomes in manifest
            failures.append(f"{fact_name}: {exc!r}")
    manifest["rollback_status"] = "FAILED" if failures else "COMPLETED"
    if failures:
        manifest["error"] = "; ".join(failures)
    manifest["status"] = "ROLLED_BACK" if not failures else "FAILED"
    manifest["completed_at"] = utc_now_text()
    write_manifest(LAKE_BUCKET, manifest)


def _snapshot_id(table) -> int | None:
    snapshot = table.current_snapshot()
    return snapshot.snapshot_id if snapshot else None


def _resolve_bronze_input(event: dict | None, context) -> BronzeInput:
    """Validate direct Lambda and Step Functions input without changing the
    existing Scheduler's ``target_date`` contract.

    Step Functions wraps user input as ``{"input": ..., "execution_id": ...}``
    so that either input mode can pass through unchanged. Direct Lambda
    invocation can continue to pass the payload at the top level.
    """
    envelope = event or {}
    payload = envelope.get("input", envelope)
    if not isinstance(payload, dict):
        raise TypeError("Silver ETL input must be a JSON object")

    input_mode = payload.get("input_mode") or INPUT_MODE_REALTIME_DATE
    processing_run_id = (
        payload.get("processing_run_id")
        or envelope.get("execution_id")
        or getattr(context, "aws_request_id", None)
    )
    if not isinstance(processing_run_id, str) or not processing_run_id:
        raise ValueError("processing_run_id or execution_id is required")

    if input_mode == INPUT_MODE_REALTIME_DATE:
        if payload.get("historical_run_id"):
            raise ValueError("historical_run_id is valid only for historical_run mode")
        target_date = payload.get("target_date") or _default_target_date()
        try:
            date.fromisoformat(target_date)
        except (TypeError, ValueError) as exc:
            raise ValueError("target_date must use YYYY-MM-DD") from exc
        return BronzeInput(
            input_mode=input_mode,
            target_date=target_date,
            processing_run_id=processing_run_id,
        )

    if input_mode == INPUT_MODE_HISTORICAL_RUN:
        historical_run_id = payload.get("historical_run_id")
        if not isinstance(historical_run_id, str) or not historical_run_id:
            raise ValueError("historical_run_id is required for historical_run mode")
        if "/" in historical_run_id or "\\" in historical_run_id:
            raise ValueError("historical_run_id must not contain a path separator")
        if payload.get("target_date"):
            raise ValueError("target_date is not used for historical_run mode")
        _require_historical_success(historical_run_id)
        return BronzeInput(
            input_mode=input_mode,
            historical_run_id=historical_run_id,
            processing_run_id=processing_run_id,
        )

    raise ValueError(f"unsupported input_mode: {input_mode}")


def _require_historical_success(historical_run_id: str) -> None:
    """A Historical upload becomes an analytical replay source only after its
    uploader writes the final completion marker."""
    key = f"bronze/historical/run_id={historical_run_id}/_SUCCESS"
    try:
        s3.head_object(Bucket=LAKE_BUCKET, Key=key)
    except Exception as exc:  # boto3 ClientError is intentionally not hidden.
        raise ValueError(
            f"Historical run is not publish-complete: s3://{LAKE_BUCKET}/{key}"
        ) from exc


def _bronze_prefixes(bronze_input: BronzeInput, event_type: str) -> tuple[str, ...]:
    if bronze_input.input_mode == INPUT_MODE_HISTORICAL_RUN:
        return (
            (
                "bronze/historical/"
                f"run_id={bronze_input.historical_run_id}/event_type={event_type}/"
            ),
        )

    assert bronze_input.target_date is not None
    year, month, day = bronze_input.target_date.split("-")
    return (
        (
            f"bronze/event_type={event_type}/source=realtime/"
            f"year={year}/month={month}/day={day}/"
        ),
    )


def _dedupe_rows(rows: list[dict], join_cols: list[str]) -> list[dict]:
    """Kinesis/Firehose는 at-least-once 전달이라 같은 event_id가 같은
    배치 안에 중복으로 들어올 수 있다. pyiceberg upsert()는 source에
    중복 키가 있으면 아예 거부하기 때문에, Iceberg에 쓰기 전에 미리
    합쳐준다(완전히 같은 이벤트 재전송이면 내용도 동일하므로 마지막
    값으로 덮어써도 무방하다)."""
    deduped: dict[tuple, dict] = {}
    for row in rows:
        key = tuple(row[col] for col in join_cols)
        deduped[key] = row
    return list(deduped.values())


def _read_bronze_prefix(prefix: str):
    """(S3 key, 파싱된 JSON dict)를 yield한다. 한 줄이 JSON으로도 파싱이
    안 되는 완전히 깨진 라인은 여기서 로그만 남기고 스킵한다(필드 누락 등
    "JSON은 맞는데 contract를 안 지키는" 케이스는 handler()의
    _MALFORMED_RECORD_ERRORS 처리에서 걸러진다)."""
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=LAKE_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            body = s3.get_object(Bucket=LAKE_BUCKET, Key=key)["Body"]
            # StreamingBody.iter_lines avoids materializing a whole Historical
            # JSONL object merely to create bounded candidate Parquet files.
            for line_no, raw_line in enumerate(body.iter_lines(), start=1):
                line = raw_line.decode("utf-8").strip()
                if not line:
                    continue
                try:
                    yield key, json.loads(line)
                except json.JSONDecodeError as exc:
                    print(f"[SKIP] malformed JSON line key={key} line={line_no} error={exc!r}")


def _read_bronze_prefixes(prefixes: tuple[str, ...]):
    for prefix in prefixes:
        yield from _read_bronze_prefix(prefix)


def _map_record(
    event_type: str,
    record: dict,
    execution_id: str,
    processed_at: datetime,
    rows_by_table: dict[str, list[dict]],
) -> None:
    data = record["data"]
    occurred_at = _parse_ts(record["occurred_at"])
    lineage = {
        "event_id": record["event_id"],
        "source": record["source"],
        "run_id": record["run_id"],
        "event_schema_version": record["schema_version"],
        "ingested_at": _parse_ts(record["ingested_at"]),
        "processed_at": processed_at,
        "processing_run_id": execution_id,
    }

    if event_type == "order_created":
        rows_by_table["fact_order"].append(
            {
                "order_id": data["order_id"],
                "store_id": data["store_id"],
                "total_amount": data["total_amount"],
                "occurred_at": occurred_at,
                **lineage,
            }
        )
        for item in data["items"]:
            rows_by_table["fact_order_item"].append(
                {
                    "order_id": data["order_id"],
                    "store_id": data["store_id"],
                    "menu_id": item["menu_id"],
                    "quantity": item["quantity"],
                    "unit_price": item["unit_price"],
                    "occurred_at": occurred_at,
                    **lineage,
                }
            )

    elif event_type == "inventory_consumed":
        rows_by_table["fact_inventory_movement"].append(
            {
                "event_id": record["event_id"],
                "store_id": data["store_id"],
                "ingredient_id": data["ingredient_id"],
                "inventory_sequence": data["inventory_sequence"],
                "movement_type": "CONSUMPTION",
                "quantity_delta": -Decimal(data["consumed_quantity"]),
                "remaining_quantity": Decimal(data["remaining_quantity"]),
                "unit": data["unit"],
                "order_id": data["order_id"],
                "purchase_order_id": None,
                "occurred_at": occurred_at,
                "source": lineage["source"],
                "run_id": lineage["run_id"],
                "event_schema_version": lineage["event_schema_version"],
                "ingested_at": lineage["ingested_at"],
                "processed_at": lineage["processed_at"],
                "processing_run_id": lineage["processing_run_id"],
            }
        )

    elif event_type == "inventory_received":
        rows_by_table["fact_inventory_movement"].append(
            {
                "event_id": record["event_id"],
                "store_id": data["store_id"],
                "ingredient_id": data["ingredient_id"],
                "inventory_sequence": data["inventory_sequence"],
                "movement_type": "RECEIPT",
                "quantity_delta": Decimal(data["received_quantity"]),
                "remaining_quantity": Decimal(data["remaining_quantity"]),
                "unit": data["unit"],
                "order_id": None,
                "purchase_order_id": data["purchase_order_id"],
                "occurred_at": occurred_at,
                "source": lineage["source"],
                "run_id": lineage["run_id"],
                "event_schema_version": lineage["event_schema_version"],
                "ingested_at": lineage["ingested_at"],
                "processed_at": lineage["processed_at"],
                "processing_run_id": lineage["processing_run_id"],
            }
        )
        rows_by_table["fact_receipt"].append(
            {
                "event_id": record["event_id"],
                "purchase_order_id": data["purchase_order_id"],
                "store_id": data["store_id"],
                "supplier_id": data["supplier_id"],
                "ingredient_id": data["ingredient_id"],
                "received_quantity": Decimal(data["received_quantity"]),
                "unit": data["unit"],
                "remaining_quantity": Decimal(data["remaining_quantity"]),
                "inventory_sequence": data["inventory_sequence"],
                "purchase_order_sequence": data["purchase_order_sequence"],
                "occurred_at": occurred_at,
                **lineage,
            }
        )

    elif event_type == "purchase_order_created":
        rows_by_table["fact_purchase_order"].append(
            {
                "purchase_order_id": data["purchase_order_id"],
                "store_id": data["store_id"],
                "supplier_id": data["supplier_id"],
                "ingredient_id": data["ingredient_id"],
                "ordered_quantity": Decimal(data["ordered_quantity"]),
                "unit": data["unit"],
                "expected_at": _parse_ts(data["expected_at"]),
                "purchase_order_sequence": data["purchase_order_sequence"],
                "occurred_at": occurred_at,
                **lineage,
            }
        )

    else:  # pragma: no cover - EVENT_TYPES로 제한되어 있어 정상 경로에선 도달 안 함
        msg = f"unsupported event_type: {event_type}"
        raise ValueError(msg)


def _parse_ts(value: str) -> datetime:
    """ISO-8601(오프셋 포함) 문자열을 timezone-aware datetime으로 파싱한다."""
    return datetime.fromisoformat(value)
