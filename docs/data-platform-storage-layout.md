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
→ Event History / Replay Source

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

Realtime Event:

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

MVP에서는 Historical 기간 동안 Master Data가 변하지 않는다고 가정하므로 하나의 일관된 snapshot으로 해당 기간을 해석할 수 있다.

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

Partition transform은 실제 Query Pattern과 Event Time을 보고 결정한다. 구현 전 후보를 확정값처럼 문서에 고정하지 않는다.

## 8. Gold

Gold에는 Historical Baseline / Analytics를 저장한다.

```text
store_ingredient_consumption_baseline
area_ingredient_consumption_baseline
cohort_ingredient_consumption_baseline

store_menu_sales_baseline
area_menu_sales_baseline
cohort_menu_sales_baseline
```

**Settlement Current State를 Gold에 저장하지 않는다.** Settlement는 Realtime correction input이며 Kinesis를 통해 Flink에 전달된다. 장기 감사 이력만 필요하면 `ops/settlement_history/`에 기록한다.

## 9. DynamoDB

DynamoDB는 Event History가 아니라 Realtime Current State를 저장한다.

### Inventory State

Grain:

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

별도의 DynamoDB `SETTLEMENT#...` item을 기본 설계로 두지 않는다. Live Event와 Settlement를 Flink가 같은 keyed state에 적용한 뒤 같은 Inventory Read Model을 갱신한다.

### Store Sales State

Grain:

```text
store_id
```

### Store Menu Sales State

Grain:

```text
store_id + menu_id
```

정확한 State JSON은 [`data-processing/04-realtime-processing.md`](data-processing/04-realtime-processing.md)를 따른다.

## 10. Settlement Stream

Settlement는 S3 partition이 아니라 별도 Kinesis Stream으로 전달한다.

```text
5분 Reconciliation
→ Settlement Kinesis
→ Flink
→ DynamoDB inventory_realtime_state
```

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

System artifact:

```text
system/flink/checkpoints/
system/flink/savepoints/
system/athena-query-results/
system/batch-artifacts/
```

Business query는 `system/`을 분석 데이터처럼 사용하지 않는다.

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