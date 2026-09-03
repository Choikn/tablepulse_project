# TABLEPULSE Data Platform Architecture Decision and Evaluation

## 1. 문서 역할

이 문서는 **왜 현재 Architecture를 선택했는가**를 기록한다. 상세 Event/Fact/State/Decision 구현은 `docs/data-processing/01~05`가 Source of Truth다.

## 2. 현재 Target Architecture

```text
Historical Generator
  ├─ events.jsonl ─────────────────────────────→ S3 Bronze
  └─ snapshot.json ────────────────────────────→ PostgreSQL Bootstrap

Realtime Backend
  PostgreSQL Operational Source of Truth
        ↓ same DB transaction
  Transactional Outbox
        ↓
  Event Publisher
        ↓
  Realtime Kinesis
     ├─→ Firehose → S3 Bronze
     └─→ Managed Flink ───────────────────────────┐
                                                  │
PostgreSQL Inventory                             │
      ↓ every 5 minutes                          │
Reconciliation Job                               │
      ↓                                          │
Settlement Kinesis ──────────────────────────────┤
                                                  ↓
                                      DynamoDB Realtime State
                                                  │
S3 Bronze → Silver Facts → Gold Baselines ───────┤
PostgreSQL Current Operational Data ─────────────┤
                                                  ↓
                                         Decision Service
```

핵심은 다음 네 가지다.

```text
1. PostgreSQL = Operational Truth
2. Bronze = Immutable Event History
3. Flink = Realtime State의 단일 처리 주체
4. Decision = Realtime + Gold + Current Operational Data 결합
```

## 3. Component Responsibility

| Component | 책임 |
| --- | --- |
| PostgreSQL | Order/Inventory/PO/Master의 Operational Current Truth |
| Transactional Outbox | DB transaction과 Event 발행의 원자적 경계 |
| Realtime Kinesis | Business Event transport |
| Firehose | Realtime Event를 S3 Bronze로 전달 |
| S3 Bronze | Event History / Replay Source |
| Silver | Canonical Atomic Business Facts |
| Reference Snapshot | Historical Batch용 Master Data 복제본 |
| Gold | Historical Baseline / Historical Analytics |
| Managed Flink | Live Event + Settlement를 결합한 Realtime State |
| Settlement Kinesis | 5분 Reconciliation 결과 전달 |
| DynamoDB | 재생성 가능한 Current Read Model |
| Decision Service | Forecast / Risk / Recommendation |

## 4. 왜 Reconciliation이 DynamoDB를 직접 수정하지 않는가

5분 Reconciliation은 PostgreSQL의 authoritative inventory state를 기준으로 Settlement를 생성한다.

```text
PostgreSQL
quantity = 9200
inventory_sequence = 1300
        ↓
Settlement
settled_quantity = 9200
settled_sequence = 1300
```

Settlement를 DynamoDB에 직접 덮어쓰면 동시에 들어오는 Live Event와 write ownership이 분리된다.

따라서:

```text
Reconciliation Job
→ Settlement Kinesis
→ Flink
→ DynamoDB
```

로 처리해 Flink를 Realtime State의 단일 처리 주체로 유지한다.

Flink의 Projection 기본식:

```text
current_quantity_projection
=
latest settled_quantity
+
valid contiguous live delta after settled_sequence
```

## 5. 왜 Realtime Event Stream과 Settlement Stream을 분리하는가

두 Stream의 의미가 다르다.

```text
Realtime Event Kinesis
= Business Mutation Stream

Settlement Kinesis
= Authoritative Correction / Checkpoint Stream
```

두 Stream 사이의 전역 ordering은 요구하지 않는다. Flink에서 둘 다 `(store_id, ingredient_id)`로 keyBy하고 `inventory_sequence`, `settled_sequence`, `settlement_version`을 이용해 상태를 결정한다.

## 6. 왜 Bronze와 Realtime State를 분리하는가

Bronze는 수신 History를 보존하고 Realtime State는 현재 조회를 빠르게 제공한다.

```text
Bronze
= append-oriented history

DynamoDB Realtime State
= key별 current state
```

Realtime State를 Event History로 사용하지 않고, Bronze를 매 요청마다 스캔해 현재 재고를 계산하지 않는다.

## 7. 왜 Silver와 Gold를 Batch로 두는가

Silver/Gold는 초 단위 serving이 아니라 장기 분석과 Historical Context를 위한 데이터다.

```text
Bronze
→ Silver Facts
→ Store / Area / Cohort Gold Baseline
```

Flink에서 동일한 Historical Fact/Gold 로직을 다시 구현하지 않는다. Realtime과 Batch가 같은 Business Result를 두 벌 계산하는 Classical Lambda Architecture를 지향하지 않는다.

## 8. 왜 Decision을 Flink/Gold에서 분리하는가

최종 Risk는 다음 세 입력을 동시에 사용한다.

```text
Realtime Current State
+ Historical Baseline
+ Current Operational Policy / PO / Recipe
```

따라서 Forecast / Stockout Risk / Reorder Recommendation은 Decision Service가 조회 시점에 계산한다.

Gold에 하루 1~2회 계산한 Risk를 저장해서 현재 Risk처럼 제공하지 않는다.

## 9. Ordering / Delivery Decision

Delivery는 at-least-once를 전제로 한다.

```text
event_id
= duplicate identity

store_id + ingredient_id
= Inventory stream

inventory_sequence
= Inventory mutation order

purchase_order_id
= PO stream

purchase_order_sequence
= PO lifecycle order
```

Transport arrival order를 Business Order로 사용하지 않는다.

## 10. Recovery Strategy

정상 복구 우선순위:

```text
Flink Checkpoint Recovery
→ Settlement 적용
→ Targeted Reprocess
→ Bronze Full Replay / Rebuild
```

모든 mismatch마다 Full Replay를 수행하지 않는다.

## 11. 선택한 기술과 이유

| 영역 | 선택 | 이유 |
| --- | --- | --- |
| Realtime Transport | Kinesis Data Streams | managed durable stream, Flink 연계 |
| Bronze Delivery | Data Firehose | Event History를 S3로 지속 전달 |
| Realtime State | Managed Flink | keyed state, checkpoint, window, sequence 처리 |
| Realtime Read Model | DynamoDB | store/ingredient current lookup |
| Batch Query/Transform | Athena | 현재 규모에서 Spark/Glue ETL보다 단순 |
| Table Format | Iceberg + Parquet | Historical table/reprocess/update 확장성 |
| Orchestration | EventBridge + Step Functions + Lambda | 현재 workflow 규모에서 Airflow 운영 부담 회피 |
| Operational Truth | PostgreSQL | transaction/locking/current business state |

## 12. 현재 채택하지 않는 구성

- Airflow: 현재 workflow 규모에서는 운영 복잡도가 더 큼.
- Glue ETL / Spark / EMR: 현재 Transform 규모에서는 과도함.
- Kafka: 현재 AWS managed transport는 Kinesis로 통일.
- Redis/OpenSearch serving: DynamoDB로 current point lookup을 먼저 충족.
- Realtime Silver 전체 생성: Flink state와 Batch Silver 책임을 분리.

## 13. 상세 구현 문서

- Event/Bronze: [`data-processing/01-event-bronze.md`](data-processing/01-event-bronze.md)
- Silver: [`data-processing/02-bronze-to-silver.md`](data-processing/02-bronze-to-silver.md)
- Reference/Gold: [`data-processing/03-reference-and-gold.md`](data-processing/03-reference-and-gold.md)
- Realtime/Reconciliation: [`data-processing/04-realtime-processing.md`](data-processing/04-realtime-processing.md)
- Decision: [`data-processing/05-decision-serving.md`](data-processing/05-decision-serving.md)
- Physical Storage: [`data-platform-storage-layout.md`](data-platform-storage-layout.md)
- Workload: [`data-platform-workload-requirements.md`](data-platform-workload-requirements.md)
