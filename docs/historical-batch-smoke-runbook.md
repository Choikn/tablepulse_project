# TABLEPULSE Historical Batch Smoke Runbook

## 목적

Historical Generator의 `events.jsonl`을 기존 Data Lake S3에 적재하고, 특정 historical `run_id`만 대상으로 Bronze → Silver → Store/Area/Cohort Baseline을 1회 검증한다.

이 runbook은 정식 EventBridge / Step Functions orchestration 전에 데이터 계약과 변환 SQL을 검증하기 위한 smoke 경로다.

## 1. 기존 Lake Bucket 확인

Data Lake S3는 TRE-24의 `infra/stacks/realtime`에서 생성한다. 새 bucket을 만들지 않는다.

```bash
cd infra/stacks/realtime
terraform output -raw lake_bucket_name
```

스크립트에서는 값을 환경변수로 전달한다.

```bash
export LAKE_BUCKET="$(terraform output -raw lake_bucket_name)"
```

bucket 이름을 코드나 SQL에 하드코딩하지 않는다.

## 2. Historical Run 입력

TRE-37의 한 run은 다음 형태다.

```text
output/historical/<run_id>/
├── events.jsonl
└── snapshot.json
```

`events.jsonl`은 여러 event type과 여러 business date가 섞인 파일이다.

## 3. Historical Bronze 업로드

단일 mixed `events.jsonl`을 final Bronze root에 그대로 복사하지 않는다.

공식 layout:

```text
s3://<lake-bucket>/bronze/historical/
  run_id=<run_id>/
    event_type=<event_type>/
      year=YYYY/month=MM/day=DD/
        part-*.jsonl
```

partition date는 EventEnvelope의 `occurred_at` business date다.

Uploader는 파일을 streaming read하고 bounded chunk 단위로 업로드한다. Event 1건마다 `PutObject`하지 않는다.

완료 후:

```text
s3://<lake-bucket>/bronze/historical/run_id=<run_id>/_SUCCESS
```

marker를 생성한다.

Snapshot은 별도 artifact다.

```text
s3://<lake-bucket>/bootstrap-snapshots/run_id=<run_id>/snapshot.json
```

## 4. Batch Foundation

`infra/stacks/application-batch`는 `realtime` Terraform remote state의 다음 output을 재사용한다.

```text
lake_bucket_name
lake_bucket_arn
```

Smoke에 필요한 최소 기반:

- Glue Catalog Database
- Athena WorkGroup
- Athena query result prefix: `system/athena-query-results/`
- Bronze read / Silver write / Glue / Athena 최소 IAM

## 5. Bronze → Silver Smoke

입력은 특정 완료 run 하나로 제한한다.

```text
s3://<lake-bucket>/bronze/historical/run_id=<run_id>/
```

검증 mapping:

```text
order_created
→ fact_order
→ fact_order_item

inventory_consumed
→ fact_inventory_movement

purchase_order_created
→ fact_purchase_order

inventory_received
→ fact_receipt
→ fact_inventory_movement
```

최소 검증:

- Bronze total/event_type/unique event_id count
- Silver Fact별 count
- order item fan-out
- receipt dual mapping
- inventory movement delta sign
- inventory_sequence 보존
- 동일 run 재실행 idempotency

## 6. Silver → Baseline Smoke

Historical Silver를 사용해 다음 Gold baseline을 생성한다.

```text
Store
- store_ingredient_consumption_baseline
- store_menu_sales_baseline

Area
- area_ingredient_consumption_baseline
- area_menu_sales_baseline

Cohort
- cohort_ingredient_consumption_baseline
- cohort_menu_sales_baseline
```

기본 grain:

```text
Store: store_id + entity_id + day_of_week + hour_of_day
Area: area_id + entity_id + day_of_week + hour_of_day
Cohort: commercial_type + store_size_bucket + seat_count_bucket
        + entity_id + day_of_week + hour_of_day
```

최소 metadata:

```text
baseline_rate
baseline_sample_days
baseline_observation_count
baseline_updated_at
processing_run_id
```

Cold Start 검증:

```text
STORE → AREA → COHORT → REALTIME_ONLY
```

## 7. 정식 Batch로 승격

Smoke에서 검증한 schema와 SQL을 버리지 않고 TRE-31의 정식 workflow에서 재사용한다.

```text
EventBridge Scheduler
→ Step Functions
→ Lambda Controller
→ Athena
→ Silver Iceberg
→ Gold Baseline
→ Authoritative Settlement
```

최종 current Forecast / Stockout Risk / Reorder Recommendation은 Batch 결과를 그대로 보여주는 것이 아니라 Decision Service가 최신 realtime primitive와 resolved baseline을 결합해 계산한다.
