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
     ├─→ Firehose → S3 Bronze ───────────────┐
     └─→ Managed Flink → DynamoDB ───────────┤
                                              │
                                    every 5 minutes
                                              ↓
                                       Reconciliation
                                     PASS     │     FAIL
                                              │       ↓
                                              │ Targeted Bronze Batch
                                              │       ↓
                                              └→ Settlement Kinesis
                                                       ↓
                                                    Flink
                                                       ↓
                                            DynamoDB correction

PostgreSQL Master → S3 Reference ─┐
S3 Bronze → Silver Facts ─────────┤
                                  ↓
                            Gold Baselines
                                  │
DynamoDB Realtime State ──────────┤
PostgreSQL Current Data ──────────┤
                                  ↓
                           Decision Service
```

핵심은 다음 다섯 가지다.

```text
1. PostgreSQL = Operational Truth / Current Decision Data
2. Bronze = Immutable Event History + Reconciliation/Replay Source
3. Flink = Realtime State의 단일 처리 주체
4. Reference Snapshot = Historical Gold용 Master 복제본
5. Decision = Realtime + Gold + PostgreSQL Current 결합
```

## 3. Component Responsibility

| Component | 책임 |
| --- | --- |
| PostgreSQL | Order/Inventory/PO/Master의 Operational Current Truth, Current Decision Data |
| Transactional Outbox | DB transaction과 Event 발행의 원자적 경계 |
| Realtime Kinesis | Business Event transport |
| Firehose | Realtime Event를 S3 Bronze로 전달 |
| S3 Bronze | Event History / Reconciliation / Replay Source |
| Silver | Canonical Atomic Business Facts |
| Reference Snapshot | Historical Batch용 Master Data 복제본 |
| Gold | Historical Baseline / Historical Analytics |
| Managed Flink | Live Event + correctness state + Settlement를 결합한 Realtime State |
| Settlement Kinesis | mismatch 시 Targeted Settlement 전달 |
| DynamoDB | 재생성 가능한 Current Read Model + 최근 reconciliation metadata |
| Decision Service | Forecast / Risk / Recommendation |

## 4. 왜 Reconciliation 기준이 Bronze + Flink인가

Reconciliation의 목적은 운영 DB 현재값을 주기적으로 복사하는 것이 아니라 **같은 realtime event stream이 durable history와 realtime processor 양쪽에서 일관되게 처리됐는지 검증하는 것**이다.

```text
Realtime Kinesis
├─→ Firehose → S3 Bronze
└─→ Flink → Realtime State
```

따라서 같은 closed ingest window에서 최소 다음을 비교한다.

```text
Bronze raw_record_count
vs
Flink input_record_count
```

그리고 Flink 내부 processing accounting과 sequence continuity를 함께 검증한다.

```text
input_record_count
= parse_reject_count
+ contract_reject_count
+ duplicate_count
+ accepted_count
```

```text
settled_sequence 후보
= 검증된 last_contiguous_sequence 이하 safe cutoff
```

PostgreSQL은 계속 Operational Truth지만 Streaming Reconciliation source로 사용하지 않는다. 현재 DB를 읽는 순간에도 mutation이 계속될 수 있고, Reconciliation이 검증하려는 대상은 Kinesis→Bronze/Flink 처리 정합성이기 때문이다.

## 5. 왜 mismatch일 때만 Settlement를 만드는가

PASS는 정상 처리 확인이다. 정상인 projection을 5분마다 다시 덮어쓸 이유가 없다.

```text
PASS
→ reconciliation result 기록
→ correction 없음

FAIL
→ 영향 key/range 식별
→ Targeted Bronze query
→ safe settled_sequence + correct settled_quantity 계산
→ Settlement Kinesis
→ Flink
→ DynamoDB correction
```

Settlement를 DynamoDB에 직접 덮어쓰지 않는 이유는 Live Event와 correction의 write ownership을 Flink 하나로 유지하기 위해서다.

Projection 기본식:

```text
current_quantity_projection
=
latest settled_quantity
+
valid contiguous live delta after settled_sequence
```

## 6. 왜 Realtime Event Stream과 Settlement Stream을 분리하는가

두 Stream의 의미가 다르다.

```text
Realtime Event Kinesis
= Business Mutation Stream

Settlement Kinesis
= Reconciliation mismatch에 대한 Correction Stream
```

두 Stream 사이의 전역 ordering은 요구하지 않는다. Flink에서 둘 다 `(store_id, ingredient_id)`로 keyBy하고 `inventory_sequence`, `settled_sequence`, `settlement_version`을 이용해 상태를 결정한다.

## 7. 왜 Bronze와 Realtime State를 분리하는가

```text
Bronze
= append-oriented history / replay / audit / reconciliation source

DynamoDB Realtime State
= key별 current state
```

Realtime State를 Event History로 사용하지 않고, Bronze를 매 요청마다 스캔해 현재 재고를 계산하지 않는다.

## 8. 왜 Silver와 Gold를 Batch로 두는가

Silver/Gold는 초 단위 serving이 아니라 장기 분석과 Historical Context를 위한 데이터다.

```text
Bronze
→ Silver Facts

PostgreSQL Master
→ S3 Reference Snapshot

Silver + Reference
→ Store / Area / Cohort Gold Baseline
```

Gold Batch가 운영 PostgreSQL을 매번 직접 대량 JOIN하지 않는다. Flink에서 동일한 Historical Fact/Gold 로직을 다시 구현하지 않는다.

## 9. 왜 Decision을 Flink/Gold에서 분리하는가

최종 Risk는 다음 세 입력을 동시에 사용한다.

```text
Realtime Current State
+ Historical Baseline
+ PostgreSQL Current Policy / PO / Recipe
```

따라서 Forecast / Stockout Risk / Reorder Recommendation은 Decision Service가 조회 시점에 계산한다.

## 10. Ordering / Delivery Decision

Delivery는 at-least-once를 전제로 한다.

```text
event_id = duplicate identity
store_id + ingredient_id = Inventory stream
inventory_sequence = Inventory mutation order
purchase_order_id = PO stream
purchase_order_sequence = PO lifecycle order
```

Transport arrival order를 Business Order로 사용하지 않는다.

## 11. Recovery Strategy

```text
Flink Checkpoint Recovery
→ Targeted Settlement
→ Targeted Reprocess
→ Bronze Full Replay / Rebuild
```

모든 mismatch마다 Full Replay를 수행하지 않는다.

## 12. 선택한 기술과 이유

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

## 13. 현재 채택하지 않는 구성

- Airflow: 현재 workflow 규모에서는 운영 복잡도가 더 큼.
- Glue ETL / Spark / EMR: 현재 Transform 규모에서는 과도함.
- Kafka: 현재 AWS managed transport는 Kinesis로 통일.
- Redis/OpenSearch serving: DynamoDB로 current point lookup을 먼저 충족.
- Realtime Silver 전체 생성: Flink state와 Batch Silver 책임을 분리.
- PostgreSQL periodic settlement checkpoint: Streaming Reconciliation 목적과 맞지 않아 사용하지 않음.

## 14. 상세 구현 문서

- Event/Bronze: [`data-processing/01-event-bronze.md`](data-processing/01-event-bronze.md)
- Silver: [`data-processing/02-bronze-to-silver.md`](data-processing/02-bronze-to-silver.md)
- Reference/Gold: [`data-processing/03-reference-and-gold.md`](data-processing/03-reference-and-gold.md)
- Realtime/Reconciliation: [`data-processing/04-realtime-processing.md`](data-processing/04-realtime-processing.md)
- Decision: [`data-processing/05-decision-serving.md`](data-processing/05-decision-serving.md)
- Physical Storage: [`data-platform-storage-layout.md`](data-platform-storage-layout.md)
- Workload: [`data-platform-workload-requirements.md`](data-platform-workload-requirements.md)
