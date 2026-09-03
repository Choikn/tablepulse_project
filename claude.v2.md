# TABLEPULSE — Claude Code 컨텍스트

> 이 파일은 AI Coding Agent용 빠른 컨텍스트다. 상세 기술 계약은 `docs/data-processing/01~05`와 관련 Git 문서가 Source of Truth다.

## 1. 프로젝트 목적

음식점 주문·재고·발주 데이터를 연결해 현재 재고와 최근 소비, Historical Baseline, Lead Time을 이용하여 **품절 위험과 발주 의사결정을 지원**한다.

자동 발주 시스템이 아니라 Human-in-the-loop Decision Support System이다.

## 2. 현재 책임 경계

```text
PostgreSQL = Backend Operational Current Truth / Current Decision Data
Bronze = Event History / Reconciliation / Replay Source
Silver = Canonical Atomic Business Facts
Reference Snapshot = Historical Batch용 Master Data
Gold = Historical Baseline / Historical Analytics
Flink = Realtime State + Correctness State + Settlement 적용
DynamoDB = 재생성 가능한 Realtime Current Read Model
Decision Service = Realtime + Gold + PostgreSQL Current를 결합한 Forecast/Risk/Recommendation
```

## 3. 전체 Architecture

```text
Historical Generator
  ├─ events.jsonl → Historical Bronze
  └─ snapshot.json → PostgreSQL Bootstrap

Realtime Request
→ FastAPI
→ PostgreSQL
→ Transactional Outbox
→ Publisher
→ Realtime Kinesis
   ├─→ Firehose → S3 Bronze ──────┐
   └─→ Flink → DynamoDB ──────────┤
                                   │
                         every 5 minutes
                                   ↓
                            Reconciliation
                           PASS   │   FAIL
                                  │     ↓
                                  │ Targeted Bronze Batch
                                  │     ↓
                                  └→ Settlement Kinesis
                                         ↓
                                       Flink
                                         ↓
                              DynamoDB correction

PostgreSQL Master → S3 Reference ─┐
Bronze → Silver ──────────────────┤
                                   ↓
                              Gold Baseline
                                   │
DynamoDB Realtime State ──────────┤
PostgreSQL Current Data ──────────┤
                                   ↓
                              Decision Service
```

## 4. Event Contract

Shared package:

```text
contracts/restaurant-contract
```

Event Type:

```text
order_created
inventory_consumed
purchase_order_created
inventory_received
```

공통 EventEnvelope:

```text
schema_version
event_id
event_type
domain
source
occurred_at
run_id
data
```

`source`는 `historical-generator` 또는 `backend`다.

`ingested_at`은 EventEnvelope field가 아니라 Data Platform ingestion metadata다.

## 5. Sequence / Dedup

```text
event_id = dedup identity
(store_id, ingredient_id) = Inventory stream
inventory_sequence = Inventory mutation order
purchase_order_id = PO stream
purchase_order_sequence = PO lifecycle order
```

Transport arrival order를 Business Order로 사용하지 않는다.

## 6. Bronze / Silver

Bronze는 EventEnvelope + `ingested_at`을 보존한다.

`bronze_event_id`, `raw_event`, `raw_payload` 같은 별도 wrapper를 기본 Contract로 만들지 않는다.

Silver mapping:

```text
order_created
├─→ fact_order
└─→ fact_order_item N

inventory_consumed
└─→ fact_inventory_movement(CONSUMPTION)

purchase_order_created
└─→ fact_purchase_order

inventory_received
├─→ fact_receipt
└─→ fact_inventory_movement(RECEIPT)
```

## 7. Realtime State

Inventory grain:

```text
store_id + ingredient_id
```

주요 DynamoDB state:

```text
current_quantity_projection
unit
recent_consumption_quantity_1h
last_receipt_at
last_applied_sequence
settled_sequence
settled_quantity
settlement_version
provisional_updated_at
```

`recent_consumption_quantity_1h`는 최근 한 시간의 수량 합이다. persisted field를 `recent_consumption_rate_1h`로 부르지 않는다.

## 8. 5분 Reconciliation / Settlement

현재 설계:

```text
S3 Bronze
+
Flink processing/state metadata
→ closed ingest window / processing accounting / sequence continuity 검사
→ PASS / FAIL
```

PASS이면 감사 결과만 기록한다. Settlement를 5분마다 무조건 발행하지 않는다.

FAIL이면:

```text
영향 key/range 식별
→ Athena Targeted Bronze query
→ safe settled_sequence까지 재계산
→ correct settled_quantity
→ Settlement Kinesis
→ Flink
→ DynamoDB correction
```

PostgreSQL inventory를 Reconciliation source로 사용하지 않는다.

Settlement 예:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "settled_sequence": 1300,
  "settled_quantity": "9200",
  "settlement_version": 18,
  "settled_at": "2026-09-03T10:25:00+09:00",
  "reconciliation_run_id": "recon-20260903-1025"
}
```

Projection:

```text
current_quantity_projection
= settled_quantity
+ SUM(valid contiguous live delta where sequence > settled_sequence)
```

Reconciliation Job이 DynamoDB를 직접 수정하지 않는다. Flink가 Realtime State의 단일 처리 주체다.

## 9. Gold / Decision

Historical Gold:

```text
PostgreSQL Master
→ S3 Reference Snapshot

Silver + Reference Snapshot
→ STORE / AREA / COHORT Baseline
```

Gold Batch에서 운영 PostgreSQL을 직접 대량 JOIN하지 않는다.

Cold Start:

```text
STORE → AREA → COHORT → REALTIME_ONLY
```

Current Decision:

```text
DynamoDB Realtime State
+ Gold Baseline
+ PostgreSQL Current Policy/PO/Recipe
→ Decision Service
```

Ingredient Risk가 authoritative하며 영향을 받는 Menu는 현재 `menu_recipe`로 연결한다.

## 10. Terraform / AWS 방향

현재 Target:

```text
Kinesis
Firehose
Managed Flink
DynamoDB
S3
Athena
Iceberg + Parquet
Glue Data Catalog
EventBridge
Step Functions
Lambda
RDS PostgreSQL
ECS Fargate
CloudWatch
Terraform / GitHub Actions
```

현재 Architecture에서는 Airflow와 Glue ETL Job/Spark/EMR을 기본 경로로 사용하지 않는다.

## 11. AI Agent 작업 규칙

- 존재하지 않는 field/schema를 임의로 만들지 않는다.
- Event Contract는 actual `restaurant-contract`를 확인한다.
- Data processing 변경 전 `docs/data-processing/01~05`를 확인한다.
- Storage 변경은 `docs/data-platform-storage-layout.md`도 갱신한다.
- PostgreSQL Operational 역할, Reference Snapshot 역할, Reconciliation 역할을 혼동하지 않는다.
- 5분 Reconciliation에 PostgreSQL current inventory를 자동으로 연결하지 않는다.
- Settlement는 mismatch correction이며 정기 checkpoint가 아니다.
- Historical `events.jsonl`과 `snapshot.json`을 같은 용도로 사용하지 않는다.
- Realtime과 Batch에서 동일 Decision Logic을 두 벌 구현하지 않는다.
- schema 변경은 기존 field로 해결할 수 없는 correctness 근거가 있을 때만 검토한다.
- 문서와 코드가 충돌하면 실제 구현 상태와 Target Contract를 명확히 구분한다.

## 12. 문서

```text
docs/data-processing/01-event-bronze.md
docs/data-processing/02-bronze-to-silver.md
docs/data-processing/03-reference-and-gold.md
docs/data-processing/04-realtime-processing.md
docs/data-processing/05-decision-serving.md

docs/data-platform-architecture-evaluation.md
docs/data-platform-storage-layout.md
docs/data-platform-workload-requirements.md
docs/historical-batch-smoke-runbook.md
```
