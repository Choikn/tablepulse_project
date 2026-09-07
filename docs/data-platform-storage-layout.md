# TABLEPULSE Storage Layout

## 1. 문서 역할

이 문서는 TABLEPULSE의 **물리 저장 위치, Partition, Key 경계**를 정의한다.

데이터의 의미와 처리 방식은 `docs/data-processing/01~05`를 따른다.

## 2. 저장소 책임

```text
PostgreSQL
→ Operational Current Truth

DynamoDB
→ Flink가 유지하는 Realtime Current Read Model

S3 Bronze
→ Event History / Reconciliation / Replay Source

S3 Silver
→ Canonical Business Fact History

S3 Reference
→ Historical Batch용 Master Snapshot

S3 Gold
→ Historical Baseline / Historical Analytics

S3 Ops
→ Reconciliation / DQ / Processing / Recovery History

S3 System
→ Flink/Athena/Batch internal artifacts
```

## 3. S3 Logical Layout

실제 bucket 이름은 Terraform output을 사용한다.

```text
s3://<lake-bucket>/
├── bronze/
│   ├── event_type=<event_type>/
│   │   └── source=realtime/
│   │       └── year=YYYY/month=MM/day=DD/hour=HH/
│   └── historical/
│       └── run_id=<run_id>/
│           ├── event_type=<event_type>/
│           │   └── year=YYYY/month=MM/day=DD/
│           │       └── part-*.jsonl
│           └── _SUCCESS
│
├── reference/
│   └── <reference-dataset>/
│
├── silver/
│   ├── fact_order/
│   ├── fact_order_item/
│   ├── fact_inventory_movement/
│   ├── fact_purchase_order/
│   └── fact_receipt/
│
├── gold/
│   ├── store_menu_sales_baseline/
│   ├── store_ingredient_consumption_baseline/
│   ├── area_menu_sales_baseline/
│   ├── area_ingredient_consumption_baseline/
│   ├── cohort_menu_sales_baseline/
│   └── cohort_ingredient_consumption_baseline/
│
├── ops/
│   ├── reconciliation_result/
│   ├── data_quality_anomaly/
│   ├── settlement_history/
│   └── processing_run/
│
├── bootstrap-snapshots/
│   └── run_id=<run_id>/snapshot.json
│
└── system/
    ├── flink/
    │   ├── checkpoints/
    │   └── savepoints/
    ├── athena-query-results/
    └── batch-artifacts/
```

## 4. Realtime Bronze

```text
Backend Outbox
→ Realtime Kinesis
→ Firehose
→ S3 Bronze
```

권장 layout:

```text
bronze/
event_type=<event_type>/
source=realtime/
year=YYYY/month=MM/day=DD/hour=HH/
```

`source=realtime`은 S3 storage 분류이고 EventEnvelope의 `source="backend"`와 다른 개념이다.

Realtime Bronze는 replay뿐 아니라 5분 Reconciliation에서 Flink 처리 상태와 비교하는 durable input이다.

### Bronze Athena External Table (`bronze_events`)

5분 Reconciliation의 `raw_record_count` 집계와 Targeted Settlement 재계산은 이
external table을 통해 Bronze NDJSON을 읽는다. TRE-29(reconciliation 스택)가 소유하고
Glue DB `<project>_<env>_lake` 에 올린다.

- SerDe: `org.openx.data.jsonserde.JsonSerDe` (case-insensitive). 최상위 컬럼
  `schema_version, event_id, event_type, domain, source, occurred_at, run_id,
  ingested_at, data` 를 모두 `string` 으로 두고 `data` 는 `json_extract_scalar` 로 접근
  (event_type별 필드 차이에 안전).
- Partition keys: `part_event_type, part_source, year, month, day, hour` (모두 `string`).
  `event_type` / `source` 는 최상위 컬럼과 이름 충돌을 피해 `part_` 접두어를 쓰고
  `storage.location.template` 로 실제 경로 세그먼트에 매핑한다.
- **Partition projection** 사용 → Glue Crawler / `MSCK REPAIR` 불필요.
- ⚠️ `year/month/day/hour` 값은 **KST wall-clock** (Firehose `custom_time_zone`).
  UTC window로 조회할 때는 KST(+9)로 변환해 파티션을 prune한 뒤 UTC `ingested_at` 으로
  다시 필터한다.
- `bronze_invalid/` (Firehose transform 실패분)은 이 table 범위 밖이다.

## 5. Historical Bronze

현재 Historical uploader 구현은 `events.jsonl`을 streaming read하면서 `event_type + occurred_at date`로 partition하고 bounded chunk로 올린다.

```text
bronze/historical/
run_id=<run_id>/
event_type=<event_type>/
year=YYYY/month=MM/day=DD/
part-*.jsonl
```

모든 Event object에는 upload boundary에서 `ingested_at`을 추가한다.

완료 marker:

```text
bronze/historical/run_id=<run_id>/_SUCCESS
```

Snapshot:

```text
bootstrap-snapshots/run_id=<run_id>/snapshot.json
```

`events.jsonl`과 `snapshot.json`은 서로 다른 artifact다.

## 6. Reference Snapshot

Historical Gold 계산에 필요한 PostgreSQL Master를 S3 Reference로 복제한다.

```text
PostgreSQL Master
→ Reference Snapshot
→ S3 reference/
→ Gold Batch
```

Gold Batch가 운영 PostgreSQL을 매번 직접 대량 JOIN하지 않는다.

MVP에서는 Historical 기간 동안 Master Data가 변하지 않는다고 가정하므로 하나의 일관된 snapshot으로 해당 기간을 해석할 수 있다.

Reference `snapshot_id`는 immutable하며 동일 ID 재사용과 동시 export를
금지한다. `store/data.jsonl`과 `area/data.jsonl` 저장이 모두 성공한 뒤
`manifest.json`을 마지막에 publish하고, 신규 manifest는 `status = COMPLETE`를
가진다. Status가 없는 legacy manifest는 호환 목적으로 읽을 수 있지만 실제 두
dataset object가 모두 존재해야 유효한 completed snapshot으로 간주한다.

정확한 dataset 이름/versioning은 Reference Snapshot 구현 시 확정한다. 아직 고정되지 않은 `snapshot_id`, `valid_from` 같은 필드를 이 문서에서 임의로 contract화하지 않는다.

## 7. Silver

Logical datasets:

```text
fact_order
fact_order_item
fact_inventory_movement
fact_purchase_order
fact_receipt
```

기본 저장 방향:

```text
Iceberg + Parquet
Glue Data Catalog
Athena
```

Iceberg physical object path 자체를 Business Contract로 사용하지 않는다.

## 8. Gold

Gold에는 Historical Baseline / Analytics를 저장한다.

Periodic Gold의 authoritative current는 dataset별 latest prefix가 아니라
`gold/current.json` 하나의 run-level pointer다. Pointer가 가리키는 모든 baseline과
`hq_store_daily_performance`는 동일한 `processing_run_id`, `reference_snapshot_id`,
`window_start`, `as_of`를 공유한다. 실제 후보 파일은
`gold/<dataset>/runs/<processing_run_id>/`에 immutable하게 남고, 실행 manifest는
`ops/gold-runs/processing_run_id=<id>/manifest.json`에 기록된다. Consumer는
lexicographic latest를 추측하지 않고 반드시 current pointer를 먼저 resolve한다.
Decision serving의 TRE-40 Baseline Adapter도 pointer를 한 번 읽어 current run을
고정한 뒤, 그 run의 Store/Area/Cohort ingredient candidate를 Athena로 point query한다.
Pointer의 dataset location 또는 row `processing_run_id`가 고정된 run과 다르면 결과를
사용하지 않는다.

```text
store_ingredient_consumption_baseline
area_ingredient_consumption_baseline
cohort_ingredient_consumption_baseline
store_menu_sales_baseline
area_menu_sales_baseline
cohort_menu_sales_baseline
```

**Settlement Current State를 Gold에 저장하지 않는다.** Gold 생성과 Settlement correction은 별도 책임이다. Settlement 장기 감사 이력만 `ops/settlement_history/`에 기록한다.

## 9. DynamoDB

DynamoDB는 Event History가 아니라 Realtime Current State를 저장한다.

Inventory grain:

```text
store_id + ingredient_id
```

Logical key 예시:

```text
PK = STORE#<store_id>
SK = INGREDIENT#<ingredient_id>
```

동일 Item 안에서 다음 Realtime/Settlement state를 함께 관리한다.

```text
current_quantity_projection
recent_consumption_quantity_1h
last_receipt_at
last_applied_sequence
settled_sequence
settled_quantity
settlement_version
provisional_updated_at
```

별도의 DynamoDB `SETTLEMENT#...` item을 기본 설계로 두지 않는다.

TRE-40 Realtime Adapter는 이 storage row의
`recent_consumption_quantity_1h`를 TRE-39 domain의
`recent_consumption_rate_per_hour`로 정규화한다. DynamoDB key와 AttributeValue,
freshness 판정 같은 물리 세부사항은 Decision Core로 전달하지 않는다.

Reconciliation용 최근 Flink window metadata는 별도 logical item/key로 유지할 수 있으며 상세 기준은 `data-processing/04-realtime-processing.md`와 Linear TRE-29를 따른다.

Periodic Gold의 Dashboard serving cache는 같은 테이블의 별도 namespace를
사용한다. `GOLD#CURRENT` pointer와
`BASELINE#INGREDIENT#<id>#DOW#<dow>#HOUR#<hour>` row는 선택된 Gold
`processing_run_id`와 provenance를 보존하며, `BATCH#SALES#<date>`는 일일
분석 표시용이다. 이 row들은 inventory `INGREDIENT#<id>` current state를
덮어쓰지 않는다. Inventory authoritative checkpoint는 Settlement Kinesis를
통해 Flink로 들어가며, Flink만 realtime inventory row를 갱신한다.

## 10. Settlement Stream

Settlement는 S3 partition이 아니라 별도 Kinesis Stream으로 전달한다.

```text
5분 Reconciliation
→ PASS: Ops 결과 기록
→ FAIL: Targeted Bronze recalculation
       → Settlement Kinesis
       → Flink
       → DynamoDB inventory_realtime_state correction
```

Settlement는 5분마다 무조건 발생하지 않는다.

권장 partition key:

```text
store_id + ingredient_id
```

Realtime Kinesis와 Settlement Kinesis 사이의 전역 ordering은 보장하지 않으며, Flink의 business sequence/version 규칙으로 상태를 결정한다.

## 11. Ops / System

장기 운영 이력:

```text
ops/reconciliation_result/
ops/data_quality_anomaly/
ops/settlement_history/
ops/processing_run/
```

### TRE-29가 쓰는 Ops 레코드 (JSONL, `date=YYYY-MM-DD/<run_id>.jsonl` 파티션)

```text
ops/reconciliation_result/date=YYYY-MM-DD/<run_id>.jsonl
  { run_id, phase: "detect"|"verify", window_start, window_end, checked_at,
    status: "PASS"|"FAIL"|"INCONCLUSIVE",
    keys: [ { store_id, ingredient_id,
              bronze_raw_record_count, bronze_unique_event_count, bronze_max_sequence,
              flink_raw_source_count, flink_accounted_count, flink_accepted_count,
              flink_duplicate_count, flink_parse_reject_count, flink_contract_reject_count,
              flink_max_seen_sequence, flink_last_contiguous_sequence,
              flink_unresolved_gap_count,
              transport_ok, accounting_ok, sequence_ok, safe_cutoff_hint, reasons[] } ] }

ops/data_quality_anomaly/date=YYYY-MM-DD/<run_id>.jsonl
  { run_id, detected_at, store_id, ingredient_id, window_start,
    anomaly_type: TRANSPORT_MISMATCH | ACCOUNTING_MISMATCH | UNRESOLVED_GAP
                  | MISSING_KEY | SETTLEMENT_NOT_APPLIED,
    reasons[], observed, expected, safe_cutoff_hint, escalate }

ops/settlement_history/date=YYYY-MM-DD/<run_id>.jsonl
  { run_id, emitted_at, store_id, ingredient_id,
    prev_settled_sequence, prev_settlement_version,
    settled_sequence, settled_quantity, settlement_version, settled_at,
    source_event_ids[], conflict, reconciliation_run_id }
```

### `ops_processing_run` 파티셔닝

`ops_processing_run`은 다음 경로에 append-only JSON Lines로 기록된다.

```text
ops/processing_run/run_date=YYYY-MM-DD/{processing_run_id}-{phase}-{request_id}.jsonl
```

`run_date`는 배치가 처리하는 `target_date`가 아니라, 해당 이벤트가 UTC 기준으로 기록(write)된 날짜다. 예를 들어 2026-09-05 target_date를 09-06 00:10 UTC에 기록하면 `run_date=2026-09-06` 파티션에 들어간다.

Glue table에서 `run_date`는 string 컬럼으로 저장되며, partition projection에서 `date` 타입으로 해석되어 Athena에서 날짜 범위 조회(예: 2026-09-01 ~ NOW)가 가능하다.

`counts` 필드는 run 종류(daily / historical / gold)마다 shape이 달라 고정 스키마로 표현하지 않고 JSON 문자열로 인코딩해 저장한다. 조회 시 애플리케이션/쿼리 레벨에서 파싱이 필요하다.

System artifact:

```text
system/flink/checkpoints/
system/flink/savepoints/
system/athena-query-results/
system/batch-artifacts/
```

Business query는 `system/`을 분석 데이터처럼 사용하지 않는다.

Periodic Gold의 authoritative pointer는 단일
`s3://<lake>/gold/current.json` object다. 기존 EventBridge Scheduler가
Silver/Gold STANDARD workflow를 하루 두 번 실행하고, Silver 성공 후에만
Periodic Gold가 새 immutable run prefix를 생성한다. Consumer는 S3 prefix나
Glue table timestamp로 latest를 추측하지 않고 이 pointer의 7개 dataset
location을 함께 resolve한다.

## 12. Source of Truth

```text
Event/Bronze        → data-processing/01-event-bronze.md
Silver              → data-processing/02-bronze-to-silver.md
Reference/Gold      → data-processing/03-reference-and-gold.md
Realtime/Settlement → data-processing/04-realtime-processing.md
Decision            → data-processing/05-decision-serving.md
Physical Storage    → 이 문서
```

Storage 변경이 Terraform, SQL, Flink, Replay에 영향을 주면 코드와 이 문서를 같은 PR에서 갱신한다.
