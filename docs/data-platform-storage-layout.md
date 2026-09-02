# TABLEPULSE Storage Layout

## 1. 문서 역할

이 문서는 TABLEPULSE의 **물리 저장 구조와 파티셔닝 계약**의 Source of Truth다.

이 문서가 답하는 질문:

- Historical `events.jsonl`은 S3 어디에 적재하는가?
- Realtime Bronze prefix와 partition은 무엇인가?
- `snapshot.json`은 어디에 저장하는가?
- Silver/Gold/Ops/System 데이터는 어떤 S3 영역을 사용하는가?
- DynamoDB의 logical key/access pattern은 무엇인가?

이 문서가 담당하지 않는 것:

- Bronze/Silver/Gold의 business 의미 → [`data-platform-logical-model.md`](data-platform-logical-model.md)
- Dataset column/type/null/validation → [`data-platform-canonical-schemas.md`](data-platform-canonical-schemas.md)
- Forecast/Cold Start/Risk/Recommendation → [`data-product-serving-contract.md`](data-product-serving-contract.md)
- Architecture 선택 근거 → [`data-platform-architecture-evaluation.md`](data-platform-architecture-evaluation.md)

## 2. 저장소 책임

```text
PostgreSQL
→ Operational Current Truth

DynamoDB
→ Realtime Serving Primitive + Current Correctness/Settlement State

S3 Bronze
→ Immutable Raw Event History / Official Replay Source

S3 Silver
→ Canonical Business Fact History (Iceberg)

S3 Gold
→ Historical Baseline / HQ Analytical Data / Settlement History

S3 Ops
→ Reconciliation / DQ / Processing Run / Recovery History
```

## 3. S3 전체 logical layout

실제 bucket 이름은 Terraform output을 사용하며 문서의 예시 이름을 실제 resource name으로 가정하지 않는다.

```text
s3://<lake-bucket>/
├── bronze/
│   ├── event_type=<event_type>/
│   │   └── source=realtime/year=YYYY/month=MM/day=DD/hour=HH/
│   └── historical/
│       └── run_id=<run_id>/
│           └── event_type=<event_type>/
│               └── year=YYYY/month=MM/day=DD/
│                   └── part-*.jsonl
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
│   ├── cohort_ingredient_consumption_baseline/
│   └── settlement/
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
    │   ├── savepoints/
    │   └── artifacts/
    ├── athena-query-results/
    ├── batch-artifacts/
    └── schemas/
```

## 4. Realtime Bronze

Realtime Event는 Backend Outbox Worker/Event Publisher → Kinesis → Firehose를 통해 Bronze에 적재한다.

```text
bronze/
event_type=<event_type>/
source=realtime/
year=YYYY/month=MM/day=DD/hour=HH/
```

S3 partition은 platform arrival 기준이다. 5분 Reconciliation을 위해 5분 단위 S3 partition을 만들지 않는다. hour partition을 prune한 뒤 `ingested_at`으로 closed 5-minute window를 filter한다.

Canonical `EventEnvelope.source`는 `backend`이며 `source=realtime` S3 partition은 storage/ingestion 분류다. 두 개념을 혼동하지 않는다.

## 5. Historical Bronze

Historical Generator의 local `events.jsonl`은 여러 `event_type`과 여러 business date가 섞인 파일이다.

따라서 다음처럼 단일 파일을 final Bronze에 직접 복사하지 않는다.

```text
# 금지
bronze/historical/run_id=<run_id>/events.jsonl
```

Historical uploader가 streaming read하여 `event_type + occurred_at business date` 기준으로 bounded chunk를 만든 뒤 다음 layout으로 적재한다.

```text
bronze/historical/
run_id=<run_id>/
event_type=<event_type>/
year=YYYY/month=MM/day=DD/
part-*.jsonl
```

원칙:

- Event 1건마다 `PutObject`하지 않는다.
- 동일 `run_id` overwrite는 기본 거부한다.
- 모든 partition upload가 성공한 뒤 run-level `_SUCCESS` marker를 만든다.
- local Canonical EventEnvelope 원본은 수정하지 않는다.
- `ingested_at`은 upload boundary의 platform metadata이며 Canonical EventEnvelope required field가 아니다.

실행 절차는 [`historical-batch-smoke-runbook.md`](historical-batch-smoke-runbook.md)를 따른다.

## 6. Bootstrap Snapshot

Historical Event History와 Final Operational Snapshot은 별도 artifact다.

```text
bootstrap-snapshots/
run_id=<run_id>/
snapshot.json
```

- `events.jsonl` → Bronze/Silver/Gold analytical history
- `snapshot.json` → PostgreSQL operational bootstrap

Historical Event 전체를 PostgreSQL에 replay하여 bootstrap하지 않는다. Snapshot은 Silver/Gold Event scan 대상이 아니다.

## 7. Silver physical layout

Silver logical datasets:

```text
fact_order
fact_order_item
fact_inventory_movement
fact_purchase_order
fact_receipt
```

저장 형식:

```text
Apache Iceberg + Parquet
Glue Data Catalog
Athena
```

Iceberg physical object path를 business contract로 고정하지 않는다. logical partition transform은 query pattern과 business/event date를 기준으로 결정한다.

초기 후보:

```text
fact_order              → days(ordered_at)
fact_order_item         → days(ordered_at)
fact_inventory_movement → days(occurred_at)
fact_purchase_order     → days(ordered_at)
fact_receipt            → days(received_at)
```

Reprocess는 `_reprocess_1` 같은 별도 business partition을 만들지 않고 동일 logical range를 idempotent하게 다시 계산한다.

## 8. Gold physical layout

Gold의 business semantics와 정확한 schema는 Logical Model/Canonical Schemas가 담당한다. 이 문서는 storage family만 정의한다.

MVP baseline families:

```text
store_menu_sales_baseline
store_ingredient_consumption_baseline
area_menu_sales_baseline
area_ingredient_consumption_baseline
cohort_menu_sales_baseline
cohort_ingredient_consumption_baseline
```

Gold는 Iceberg + Parquet + Glue Catalog를 기본으로 한다. Forecast/Risk/Recommendation의 최신 사용자 응답을 Gold table 자체의 책임으로 두지 않는다.

## 9. Ops / System

Ops history:

```text
ops/reconciliation_result/
ops/data_quality_anomaly/
ops/settlement_history/
ops/processing_run/
```

MVP에서는 JSON Lines 또는 Parquet로 시작할 수 있고 UPDATE/MERGE 요구가 생긴 dataset만 Iceberg 전환을 검토한다.

System artifact:

```text
system/flink/checkpoints/
system/flink/savepoints/
system/flink/artifacts/
system/athena-query-results/
system/batch-artifacts/
system/schemas/
```

Business analytical query는 `system/`을 scan하지 않는다.

## 10. DynamoDB logical key boundary

DynamoDB는 analytical history가 아니라 재생성 가능한 current serving/correctness state를 저장한다.

### Inventory realtime primitive

Grain:

```text
(store_id, ingredient_id)
```

logical key 예시:

```text
PK = STORE#<store_id>
SK = INGREDIENT#<ingredient_id>
```

최소 payload 의미는 Logical Model의 Realtime Serving contract를 따른다.

### Settlement state

Grain:

```text
(store_id, ingredient_id)
```

logical key 예시:

```text
PK = SETTLEMENT#STORE#<store_id>
SK = INGREDIENT#<ingredient_id>
```

### Reconciliation window metadata

Grain:

```text
(store_id, ingredient_id, window_start)
```

logical key 예시:

```text
PK = RECON#STORE#<store_id>#INGREDIENT#<ingredient_id>
SK = WINDOW#<YYYY-MM-DDTHH:MM>
```

최근 operational metadata에는 TTL을 적용할 수 있으며 장기 감사 이력은 S3 Ops에 남긴다.

## 11. 변경 규칙

저장 경로/partition/key 변경이 코드, Terraform, Athena query, Glue table 또는 replay procedure에 영향을 준다면 이 문서를 같은 PR에서 갱신한다.

질문이 **“어디에 저장하는가 / 어떤 partition 또는 key를 사용하는가?”**라면 이 문서가 첫 번째 Source of Truth다.
