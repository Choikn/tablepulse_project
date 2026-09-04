# TABLEPULSE Historical Batch Smoke Runbook

## 목적

Historical Generator의 한 `run_id`를 대상으로:

```text
events.jsonl
→ Historical Bronze
→ Silver Facts
→ Reference Join
→ Store / Area / Cohort Gold Baseline
```

을 작은 단위로 검증한다.

이 Smoke는 Realtime Kinesis/Flink 완료 여부와 독립적으로 Batch Data Contract를 검증하기 위한 경로다.

## 1. Historical Run 입력

```text
generator/output/historical/<run_id>/
├── events.jsonl
└── snapshot.json
```

`events.jsonl`은 여러 Event Type과 날짜가 섞인 Canonical Event History다.

`snapshot.json`은 동일 Run 종료 시점의 Operational Bootstrap State이며 Batch Fact 입력이 아니다.

## 2. Historical Bronze 업로드

실행:

```bash
cd generator

uv run python -m scripts.upload_historical_run \
  --run-id <run_id> \
  --bucket <lake-bucket>
```

현재 uploader 구현은 streaming read + bounded chunk 방식으로 다음 경로에 적재한다.

```text
bronze/historical/
run_id=<run_id>/
event_type=<event_type>/
year=YYYY/month=MM/day=DD/
part-*.jsonl
```

모든 Event에는 upload 시점의 `ingested_at`이 추가된다.

완료 marker:

```text
bronze/historical/run_id=<run_id>/_SUCCESS
```

Snapshot:

```text
bootstrap-snapshots/run_id=<run_id>/snapshot.json
```

같은 `run_id`가 이미 존재하면 기본적으로 overwrite하지 않는다.

## 3. Bronze 확인

최소 확인:

```text
_SUCCESS 존재
Event Type별 object 존재
Event의 run_id 일치
source = historical-generator
ingested_at 존재
occurred_at 보존
```

Bronze에서 `event_id` dedup을 수행하지 않는다.

## 4. Bronze → Silver Smoke

대상 mapping:

```text
order_created
├─→ fact_order
└─→ fact_order_item N

inventory_consumed
└─→ fact_inventory_movement

purchase_order_created
└─→ fact_purchase_order

inventory_received
├─→ fact_receipt
└─→ fact_inventory_movement
```

최소 검증:

- `event_id` 기반 idempotency
- Order Item fan-out
- Receipt dual mapping
- Consumption delta 음수 / Receipt delta 양수
- Decimal precision
- `inventory_sequence` 보존
- Event lineage 보존
- 같은 `run_id` 재실행 시 duplicate Fact 미생성

정확한 Fact 구조는 [`data-processing/02-bronze-to-silver.md`](data-processing/02-bronze-to-silver.md)를 따른다.

## 5. Reference Snapshot 준비

Gold는 Silver Fact만으로 Area/Cohort를 계산할 수 없으므로 분석에 필요한 Master Data Snapshot을 준비한다.

```text
PostgreSQL Master
→ Reference Snapshot
→ S3 Reference
```

MVP Historical 기간에는 Master가 변하지 않는다고 가정한다.

Smoke에서는 최소한 다음 관계를 읽을 수 있어야 한다.

```text
store_id → area_id
store → commercial_type / store_size / seat_count
menu / ingredient / supplier
menu_recipe
```

Reference의 exact physical dataset/versioning은 구현 단계에서 고정하되 아직 없는 synthetic field를 임의로 추가하지 않는다.

## 6. Silver → Gold Baseline Smoke

Ingredient:

```text
store_ingredient_consumption_baseline
area_ingredient_consumption_baseline
cohort_ingredient_consumption_baseline
```

Menu:

```text
store_menu_sales_baseline
area_menu_sales_baseline
cohort_menu_sales_baseline
```

Grain:

```text
Store
= store_id + entity_id + day_of_week + hour_of_day

Area
= area_id + entity_id + day_of_week + hour_of_day

Cohort
= commercial_type + store_size_bucket + seat_count_bucket
  + entity_id + day_of_week + hour_of_day
```

Ingredient 핵심 Metric 이름은 `avg_consumption_quantity_per_hour` 방향을 사용한다.

최소 provenance:

```text
baseline_sample_days
baseline_observation_count
baseline_updated_at
processing_run_id
```

정확한 Gold 구조는 [`data-processing/03-reference-and-gold.md`](data-processing/03-reference-and-gold.md)를 따른다.

## 7. Cold Start 후보 확인

Smoke 결과로 다음 후보가 실제 조회 가능한지 확인한다.

```text
STORE
→ AREA
→ COHORT
→ REALTIME_ONLY
```

Smoke 단계에서는 Decision Service 전체를 구현하지 않아도 된다. 각 Grain의 Baseline Row가 생성되고 sample metadata가 존재하는지 확인하면 된다.

## 8. 정식 Batch로 승격

Smoke에서 검증한 SQL/transform을 정식 Batch에서 재사용한다.

```text
EventBridge Scheduler
→ Step Functions
→ Lambda Controller
→ Athena
→ Silver Iceberg
→ Gold Baseline
```

Periodic Batch가 최종 현재 Stockout Risk를 저장하지 않는다.

최종 Decision은:

```text
DynamoDB Realtime State
+ Gold Baseline
+ PostgreSQL Current Data
→ Decision Service
```

에서 계산한다.

5분 Reconciliation/Settlement는 이 Historical Batch Smoke와 다른 경로이며 [`data-processing/04-realtime-processing.md`](data-processing/04-realtime-processing.md)를 따른다.
