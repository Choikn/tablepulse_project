# TABLEPULSE Data Platform Physical Architecture 후보 평가

## 1. 목적과 범위

이 문서는 확정된 Logical Model과 Dataset Workload Requirements를 Physical
Architecture capability로 변환하고, 이를 만족하는 후보 Architecture를 비교한다.
구현 계획이나 특정 AWS/오픈소스 제품의 도입 결정 문서가 아니다.

평가 흐름은 다음과 같다.

```text
Logical Model → Workload Requirements → Architecture Capability
              → Candidate Architecture → Requirement-based Comparison → ADR 후보
```

기존 책임 경계는 변경하지 않는다.

```text
PostgreSQL = 현재 실제 운영 상태의 Source of Truth
Bronze     = 실제 수신 Event History + 공식 Analytical Replay Source
Silver     = Canonical Atomic Business History
Gold       = Store Manager용 집계·파생·예측 결과
Operations = Pipeline Health + Data Quality
```

따라서 어떤 후보도 Silver/Gold를 Operational Source of Truth로 만들지 않는다.

## 2. Source Documents

이 평가는 다음 문서의 확정된 의미를 그대로 사용한다.

- [`data-platform-logical-model.md`](data-platform-logical-model.md): Event Contract,
  Bronze/Silver/Gold 모델, Sequence와 Replay 의미
- [`data-platform-workload-requirements.md`](data-platform-workload-requirements.md):
  Dataset workload, R1–R10, Freshness와 Volume 근거

현재 Event는 `order_created`, `inventory_consumed`,
`purchase_order_created`, `inventory_received`다. Backend Outbox 전달은
at-least-once이며 potentially out-of-order이다. `event_id`는 duplicate identity이고,
`inventory_sequence` 및 `purchase_order_sequence`는 각각 business mutation order다.

## 3. Architecture Requirements

R1–R10을 구현 기술이 아닌 Architecture capability로 바꾸면 다음과 같다.

| Capability | 연결 Requirement | Architecture가 제공해야 하는 것 |
| --- | --- | --- |
| A1. Immutable raw retention | R1 | valid Event와 Reject를 append-only로 보존하고, duplicate/out-of-order arrival과 schema version을 잃지 않는다. |
| A2. Canonical idempotent transform | R2 | `event_id` Dedup, deterministic fan-out, Event→Fact 변환을 Replay에도 동일하게 적용한다. |
| A3. Business stream validation | R3 | `(store_id, ingredient_id)` 및 `purchase_order_id`별 normal/gap/out-of-order/stale/`sequence_conflict`를 검출·보존한다. Global ordering은 요구하지 않는다. |
| A4. Event-time derived processing | R4 | `occurred_at` 기준 window, late Event 재계산, 최근 판매/소비율을 처리한다. |
| A5. Direct rebuild path | R5 | Realtime ingestion을 재호출하지 않고 Bronze→Silver 전체/기간 Replay 및 Silver→Gold rebuild를 수행한다. |
| A6. Dual processing cadence | R6 | Near-Realtime Gold와 batch historical baseline/reconciliation을 분리해 지원한다. |
| A7. Analytical access | R7 | recent range scan, store/menu/ingredient aggregation, 장기 historical scan을 지원한다. |
| A8. Interactive result serving | R8 | Store Manager가 최신 Gold 결과를 Store 중심으로 interactive하게 조회한다. |
| A9. Pipeline observability | R9 | latency, freshness, duplicate/reject, sequence anomaly, replay 상태를 측정·조사한다. |
| A10. Reproducible reference input | R10 | `dim_*`, `menu_recipe`, `store_reorder_policy`의 처리 시점 snapshot/version을 기록하고 Replay에서 선택할 수 있다. |

### Normal Path와 Replay Path의 공통 원칙

```text
Normal Path
Backend Outbox → Ingestion → Bronze → Canonical Processing → Silver → Gold → Serving

Replay Path
Bronze → Replay Processing → Silver Rebuild → Gold Rebuild
```

Replay는 Ingestion을 다시 호출하지 않는다. Bronze가 공식 Analytical Replay Source이며,
Reference Data는 처리 run이 선택한 snapshot/version을 함께 기록해야 한다. 현재
Historical BOM/lead-time history는 Data Gap이므로 없는 이력을 만들어 재현하지 않는다.

## 4. Constraints / Unknowns와 Scale Scenario

| 항목 | 상태 | 평가에서의 취급 |
| --- | --- | --- |
| 6개월 Historical 결과: 12,897 Events, 2,190 Orders | MEASURED | 현재 규모(S0)의 근거 |
| 약 5.89 Events/Order | DERIVED | Fact fan-out 및 Bronze write 특성의 근거 |
| 30일 단순 환산 약 2.1k Events, 약 365 Orders | DERIVED | Production SLA/용량이 아님 |
| Gold/Silver 1–5분, Gold ≤5분 | PROPOSED | Store 운영용 목표; 확정 SLA가 아님 |
| Store 수, peak throughput, 사용자 동시성, retention, late Event 허용 범위 | UNKNOWN | 숫자로 가정하지 않으며 ADR/Open Question으로 남김 |

현재 규모와 Architecture가 실습할 목표 규모를 분리한다.

| Scenario | 의미 | 평가 관점 |
| --- | --- | --- |
| S0 — Current | 현재 Generator/Historical 측정 규모 | 최소 구현·비용·디버깅 |
| S1 — Multi-store | Store 수와 Producer 병렬화 증가 | partition 및 consumer scaling |
| S2 — High Event Throughput | Order/Inventory Event가 빠르게 증가 | parallel processing, hot partition |
| S3 — Processing Pressure | 발생 속도가 처리 속도를 초과 | backlog, lag, backpressure |
| S4 — Disorder | duplicate, out-of-order, late Event, gap | Dedup, state, late correction |
| S5 — Failure / Recovery | consumer/processor 재시작과 복구 | checkpoint, retry, idempotency, observability |
| S6 — Historical Rebuild | 장기간 Bronze에서 Silver/Gold 재생성 | replay throughput, reference reproducibility |

S1–S6는 Production traffic이 이미 확정됐다는 주장이 아니다. 실제 Data Platform
pattern의 Scale-out, 장애, Replay를 실습하기 위한 SIMULATED SCALE 및 TARGET
ARCHITECTURE SCALE 평가 시나리오다.

## 5. Evaluation Criteria

우선순위는 다음과 같다.

1. Logical/Workload Requirement 충족
2. Data Correctness
3. Replay/Recovery
4. Scale-out Architecture 학습 가치
5. Failure/Recovery 실습 가능성
6. Observability/Debuggability
7. 현재 MVP 구현 가능성
8. Operational Complexity
9. Cost
10. Future Scalability

각 Technology는 아래 세 관점을 분리해 판단한다.

- **CURRENT SCALE NECESSITY:** S0에서 실제로 필요한가?
- **SCALE-OUT JUSTIFICATION:** S1–S6에서 어느 Requirement를 위해 필요한가?
- **LEARNING / OPERATIONAL VALUE:** 실제 운영·장애·복구를 실습할 가치가 있는가?

## 6. Candidate A — Bronze-first Micro-batch + Materialized Gold

### Pattern과 책임

짧은 주기의 stateless 또는 제한된 상태의 micro-batch processor가 Bronze를 읽어
Silver와 Gold를 갱신하는 가장 단순한 이중 경로 Architecture다. Near-Realtime은
**PROPOSED** 1–5분/≤5분 cadence로 달성하며, batch는 baseline·reconciliation·replay를
담당한다. 이 cadence는 확정 SLA가 아니다.

```text
                         ┌─────────────────────────┐
                         │ Backend PostgreSQL      │
                         │ Operational Source Truth│
                         └───────────┬─────────────┘
                                     Outbox
                                       │
                                       ▼
                         ┌─────────────────────────┐
                         │ Ingestion               │
                         │ validate / reject route │
                         └───────────┬─────────────┘
                                     │
                 ┌───────────────────┴───────────────────┐
                 ▼                                       ▼
       ┌──────────────────┐                    ┌──────────────────┐
       │ Bronze raw Event │                    │ Bronze Reject    │
       │ append-only      │                    │ append-only      │
       └────────┬─────────┘                    └───────┬──────────┘
                │                                      │
      ┌─────────┴───────────┐                    Ops / DQ metrics
      ▼                     ▼
 NRT micro-batch      Batch / Replay
 Dedup, Sequence      period/full rebuild
 fan-out, ref join          │
      └─────────┬───────────┘
                ▼
       ┌──────────────────┐       ┌─────────────────────┐
       │ Silver Facts     │──────▶│ Gold materialized    │──▶ Store Manager API/UI
       │ + ref version    │       │ latest results       │
       └──────────────────┘       └─────────────────────┘
```

Reference Data는 versioned snapshot으로 processor에 제공하고, 각 processing run이
사용한 snapshot/version을 기록한다. Replay는 Bronze와 해당 reference version을
직접 읽는다.

```text
Reference Source → versioned Reference Snapshot ─┬→ NRT/Batch transformation
                                                 └→ Replay transformation
                                                      (selected version recorded)
```

### 가능한 Technology Mapping (선택 아님)

| Logical Component | 후보군 | 필요 조건과의 연결 |
| --- | --- | --- |
| Raw/Reject Bronze | Object Storage, 예: Amazon S3 | A1/A5의 durable append와 long replay scan |
| NRT/Batch processor | 일반 Consumer, scheduled micro-batch, batch compute | A2–A6; 1–5분 cadence에서 Dedup/Sequence/window 재계산 |
| Silver analytical files | Parquet 등 columnar format | A7의 long scan과 batch aggregation |
| Gold materialization/serving | materialized result + API, analytical store 또는 별도 serving store 후보 | A8; 최신 Store 결과 point lookup |
| Metrics/Anomaly | Metrics backend, 예: CloudWatch | A9; freshness/latency/replay visibility |

Kafka/Kinesis, Flink, Iceberg, Glue Catalog, Athena/Trino, dbt, Redis는 이 후보의
필수 구성요소가 아니다. 필요가 확인되면 대체 구현으로만 평가한다.

### Scale-out 특성

`store_id`, `ingredient_id`, `menu_id`, event time을 partition/scan key 후보로 두되,
현재는 partition count나 worker 수를 확정하지 않는다. S1/S2에서는 batch partition을
늘릴 수 있지만, S3의 지속적 lag·S4의 stateful late correction·S5의 checkpoint 복구는
별도 구현 규칙이 필요하다. 따라서 S0/S6에는 강하지만, continuous stream processing
실습과 state distribution에는 제한적이다.

## 7. Candidate B — Durable Stream + Stateful Processing + Bronze Replay

### Pattern과 책임

durable transport가 Event를 partition 단위로 전달하고, stateful stream processor가
Dedup, Sequence Validation, event-time window 및 late Event correction을 처리한다.
Bronze는 stream의 단기 재처리 수단이 아니라 장기·공식 Replay Source로 계속 유지한다.

```text
                         ┌─────────────────────────┐
                         │ Backend PostgreSQL      │
                         └───────────┬─────────────┘
                                     Outbox
                                       │
                                       ▼
                     ┌──────────────────────────────┐
                     │ Durable Transport / Ingestion │
                     │ partition, lag, retry        │
                     └───────────┬───────────┬──────┘
                                 │           │
                                 ▼           ▼
                   ┌──────────────────┐  ┌──────────────────┐
                   │ Bronze raw Event │  │ Bronze Reject    │
                   │ official replay  │  │ + DQ             │
                   └────────┬─────────┘  └──────────────────┘
                            │
                            ▼
                  ┌─────────────────────────┐
                  │ Stateful NRT Processing │
                  │ event time / state /    │
                  │ Dedup / Sequence / late │
                  └──────────┬──────────────┘
                             │
               ┌─────────────┴──────────────┐
               ▼                            ▼
     ┌──────────────────┐         ┌─────────────────────┐
     │ Silver Facts     │───────▶ │ Gold materialized    │──▶ Store Manager API/UI
     │ + ref snapshot   │         │ latest results       │
     └──────────────────┘         └─────────────────────┘
               ▲
               │ Bronze direct replay + batch baseline/rebuild
               └────────────────────────────────────────────
```

Transport partition key와 business sequence는 다르다. 같은 key는 processing locality와
순서를 돕지만 already out-of-order인 publish order를 자동으로 business order로
복구하지 않는다. processor state가 `event_id` Dedup과 `inventory_sequence`/PO Sequence
anomaly를 별도로 판단해야 한다.

```text
Reference Source → versioned Reference Snapshot ─┬→ Stateful NRT processor
                                                 └→ Bronze replay/batch processor
                                                      (run이 snapshot version 기록)
Ops metrics/anomalies ← Ingestion, transport lag, processor state, Bronze/Silver/Gold run
```

### 가능한 Technology Mapping (선택 아님)

| Logical Component | 후보군 | 필요 조건과의 연결 |
| --- | --- | --- |
| Durable transport | Kafka 또는 Amazon Kinesis Data Streams | S1–S3의 partition, consumer scaling, lag/backpressure 관측 |
| Stateful NRT processor | Apache Flink 또는 AWS Managed Service for Apache Flink | A3/A4의 keyed state, event-time window, late Event, checkpoint/recovery |
| Bronze/long replay | Object Storage, 예: Amazon S3 + Parquet | A1/A5/A7의 immutable long retention과 full/period scan |
| Table/catalog/query option | Apache Iceberg, Glue Catalog, Athena/Trino 후보 | correction/schema evolution 및 historical scan 요구가 커질 때 |
| Gold serving | materialized result + API; serving database 후보 | A8의 low-latency latest lookup |
| transformation/metrics | dbt, CloudWatch 등 후보 | batch semantic model/observability; 각각 별도 필요성 검토 |

### Scale-out 특성

S1/S2에서 partition별 consumer parallelism과 keyed state distribution을 제공한다.
S3에서는 lag/backpressure를 관측하고, S5에서는 checkpoint/restart/reprocessing을
실습할 수 있다. hot partition은 특정 Store/Ingredient가 과도하게 집중될 때의 위험이며,
partition key, state skew, replay throughput을 관찰 대상으로 둔다. S6은 Bronze direct
replay로 수행하므로 transport retention에 장기 분석 복구를 의존하지 않는다.

## 8. Requirement Traceability Matrix

등급: **STRONG**(구조적으로 직접 지원), **SUPPORTED**(명시적 구현 규칙 필요),
**PARTIAL**(가능하나 운영/복구 제약 큼), **WEAK**(MVP 기준 부적합).

| Requirement | Candidate A | Candidate B |
| --- | --- | --- |
| R1 Raw/Reject 보존 | **STRONG** — immutable Bronze 중심 | **STRONG** — stream과 별개로 Bronze 공식 보존 |
| R2 `event_id` Dedup | **SUPPORTED** — deterministic micro-batch merge | **STRONG** — keyed state + idempotent sink |
| R3 Sequence Validation | **SUPPORTED** — short cadence state/re-evaluation | **STRONG** — keyed state에서 continuous 검출 |
| R4 Event-time Window | **SUPPORTED** — window 재계산/late policy 필요 | **STRONG** — watermark/window/late state에 적합 |
| R5 Replay/Rebuild | **STRONG** — Bronze direct batch replay | **STRONG** — Bronze direct replay, streaming path 비의존 |
| R6 NRT + Batch | **SUPPORTED** — cadence가 proposed freshness를 충족할 때 | **STRONG** — NRT stateful path + 독립 batch |
| R7 Historical/Recent Query | **SUPPORTED** — columnar scan + materialized Gold 필요 | **SUPPORTED** — 동일 analytical storage/serving 선택 필요 |
| R8 Interactive Gold Serving | **SUPPORTED** — materialized result을 API가 조회 | **SUPPORTED** — stream만으로 해결되지 않으며 materialization 필요 |
| R9 Observability | **SUPPORTED** — scheduler/run/lag/dq metric 설계 필요 | **STRONG** — transport lag, checkpoint, state, processor metric까지 관측 |
| R10 Reference Replay | **SUPPORTED** — run별 snapshot version 기록 | **SUPPORTED** — stream/batch 모두 snapshot version 규칙 필요 |

## 9. Non-functional Comparison

| 항목 | Candidate A | Candidate B |
| --- | --- | --- |
| S0 구현 복잡도 | LOW | HIGH |
| 운영 복잡도 | LOW–MEDIUM | HIGH |
| Replay 단순성 | HIGH — Bronze batch 직접 실행 | HIGH — Bronze direct replay; state reset/run 관리 필요 |
| Debuggability | HIGH — run 단위 입력/출력 추적 | MEDIUM — distributed state, watermark, checkpoint 조사 필요 |
| Local Development | HIGH | MEDIUM–LOW |
| AWS 배포/인프라 수 | LOW | HIGH |
| 현재 규모 비용 | LOW | MEDIUM–HIGH |
| S1–S3 scale-out | PARTIAL | STRONG |
| S4 disorder/late state | SUPPORTED | STRONG |
| S5 failure/recovery 실습 | PARTIAL | STRONG |
| S6 rebuild throughput | SUPPORTED | STRONG, 단 Bronze scan/storage 설계에 의존 |
| 학습/운영 가치 | MEDIUM | HIGH |

## 10. Failure / Replay Comparison

| Scenario | Candidate A | Candidate B |
| --- | --- | --- |
| Ingestion 중단 | Outbox retry 후 Bronze 수신 재개; freshness metric으로 탐지 | transport lag/consumer lag 및 Bronze freshness로 탐지; 재개 후 partition별 처리 |
| Duplicate delivery | Bronze에는 보존, Silver deterministic Dedup | Bronze에는 보존, state/sink Dedup; state recovery에도 idempotency 필요 |
| Out-of-order/late | Fact 저장 후 anomaly 및 window 재계산; policy 구현 필요 | keyed state/watermark로 검출·late correction, policy와 state retention 필요 |
| Silver processor 장애 | Bronze가 recovery point; 미처리 기간 재실행 | checkpoint 또는 Bronze replay로 복구; checkpoint 정확성 관측 필요 |
| Transformation bug | 영향 기간을 Bronze에서 재처리하고 Silver/Gold rebuild | 동일; job version/state reset 및 replay run 격리가 추가 과제 |
| Gold processor 장애 | Silver에서 Gold만 rebuild; Operational DB에 영향 없음 | Silver에서 Gold materialization rebuild; stream sink/state 점검 필요 |
| Reference 오류 | snapshot/version을 고쳐 영향을 받은 run만 replay | 동일; stream 처리에서 reference version 교체 시 경계/재처리 관리 필요 |
| Replay 중 장애 | run checkpoint 또는 idempotent restart로 Bronze 범위 재실행 | checkpoint/recovery 또는 replay job 재시작; partial sink 결과 Dedup 필요 |

## 11. Cost / Complexity 및 Technology 가치 검토

비용은 Production volume이 UNKNOWN이므로 정밀 가격이 아닌 구조적 등급이다.

| Technology / Component | Current Scale Necessity | Scale-out Justification | Learning / Operational Value | 현재 평가 |
| --- | --- | --- | --- | --- |
| Object Storage (예: S3) | HIGH | HIGH — long retention, full/period replay, historical scan | HIGH — immutable Bronze/recovery 실습 | 모든 후보에 필요한 Bronze capability 후보 |
| Parquet | MEDIUM | HIGH — columnar historical scan/aggregation | MEDIUM | Bronze/Silver analytical representation 후보 |
| Kafka / Kinesis | LOW | HIGH — S1–S3 partitioning, consumer scaling, lag/backpressure | HIGH — consumer failure, lag, replay boundary 실습 | Candidate B에서 정당화 가능; A에는 필수 아님 |
| Flink | LOW | HIGH — event-time window, keyed sequence state, late Event, high throughput | HIGH — checkpoint, stateful operator, recovery, backpressure | Candidate B의 핵심; 현재 volume만으로 필수 아님 |
| Iceberg | LOW | MEDIUM–HIGH — schema evolution, correction/upsert, concurrent table write, large replay | HIGH — table maintenance/rebuild 실습 | plain append files로 부족해질 때 후보 |
| Glue Catalog | LOW | MEDIUM — shared table discovery/governance | MEDIUM | table/catalog 운영 요구가 생길 때 후보 |
| Athena / Trino | LOW | MEDIUM — ad-hoc historical/cross-store scan | MEDIUM | Serving이 아니라 분석/검증 query 필요 시 후보 |
| dbt | LOW | MEDIUM — batch semantic transform/test/lineage | MEDIUM | batch baseline과 Gold model이 커질 때 후보 |
| 별도 Serving Database | LOW | MEDIUM–HIGH — interactive concurrency/latency 분리 | MEDIUM | Gold API가 analytical scan으로 SLA를 못 맞출 때 후보 |
| Observability Stack | MEDIUM | HIGH — lag/freshness/replay/failure visibility | HIGH — S3–S5 장애 실습 | A9를 위해 필요하나 제품은 OPEN |

`Flink`, `Kafka/Kinesis`, `Iceberg`를 단지 현재 Event 수가 작다는 이유로
OVERENGINEERING으로 단정하지 않는다. Candidate B는 A3/A4, S1–S5 및 실제
stateful processing 학습이라는 명확한 지불 근거가 있다. 반대로 모든 후보에 이들을
넣는 것은 R1–R10이 요구하지 않는 복잡성을 강제한다.

## 12. Recommended Architecture

### Minimal MVP Architecture

**Candidate A — Bronze-first Micro-batch + Materialized Gold**가 현재 측정 규모만을
처리하는 가장 단순하고 합리적인 Architecture다.

- Bronze가 A1/A5의 raw retention과 Replay 기준점을 단순하게 제공한다.
- short-cadence processor가 proposed 1–5분/≤5분 목표를 만족하는지 검증할 수 있다.
- `event_id` Dedup, Sequence anomaly, late Event 재계산을 명시적인 transformation
  규칙으로 구현·테스트할 수 있다.
- Silver→Gold rebuild와 Store Manager serving 경로가 stream runtime에 종속되지 않는다.

수용하는 한계는 continuous keyed state, backpressure, checkpoint 회복을 production-like
수준으로 실습하기에는 약하다는 점이다.

### Production-like Learning Architecture

**Candidate B — Durable Stream + Stateful Processing + Bronze Replay**는
TABLEPULSE의 실제 Data Platform 학습 목표에 가장 잘 맞는 Architecture다.

현재 S0 Volume 때문에 필수는 아니다. 그러나 아래 실제 Requirement와 직접 연결된다.

- A3: `inventory_sequence`/`purchase_order_sequence` keyed state와 anomaly 검출
- A4: Event-time window, late Event, rolling sales/consumption update
- A6: NRT path와 batch/replay path의 분리
- A9 및 S3–S5: lag, backpressure, checkpoint, processor restart, failure recovery 관측

**프로젝트의 구현 대상으로는 Candidate B를 PROPOSED RECOMMENDATION으로 둔다.**
이 추천은 "현재 TablePulse에 Flink가 반드시 필요하다"는 뜻이 아니다. 실제
stateful processing Requirement와 Scale-out/Failure/Replay 실습 목표가 선택의 비용을
지불한다는 판단이다. Bronze direct replay와 Gold materialization을 유지해, stream
transport나 processor를 Analytical Source of Truth로 만들지 않는다.

### 의도적으로 피하는 복잡성

- Iceberg/Catalog/query engine은 Candidate B를 선택해도 자동 포함하지 않는다. 현재는
  append-oriented Bronze/Silver와 replay가 핵심이며, table format의 atomic update,
  multi-writer, 대규모 schema evolution 요구는 CONFIRMED가 아니다.
- Trino/Athena는 Gold serving 기본 경로가 아니다. ad-hoc/long historical scan이 실제로
  필요한지 확인한 뒤 선택한다.
- Redis 또는 별도 Serving DB는 current query concurrency가 UNKNOWN이므로 자동 도입하지
  않는다. Gold materialized result와 API라는 capability만 확정한다.
- Kafka와 Kinesis 중 하나, Flink의 managed/self-managed 형태, Object Storage/format,
  metrics backend는 ADR에서 cost/운영 제약을 확인한 뒤 선택한다.

## 13. Overengineering Review와 Upgrade Triggers

| 복잡성 | 정당화되는 경우 | 아직 자동 도입하지 않는 이유 |
| --- | --- | --- |
| Durable streaming transport | S1–S3 consumer parallelism, lag/backpressure 실습 | S0의 raw retention/replay는 Bronze가 담당 가능 |
| Stateful stream processor | A3/A4, S4/S5 state·late event·checkpoint 실습 | 단순 cadence 처리로 proposed freshness가 충족되면 최소 MVP에는 필수 아님 |
| Lakehouse table format/catalog | concurrent writers, correction/upsert, schema evolution, large rebuild | 현재 logical facts는 mostly append-oriented이며 이러한 scale need는 UNKNOWN |
| Separate serving store | analytical query가 interactive Gold를 만족하지 못함 | manager concurrency/latency SLA가 UNKNOWN |

Candidate A에서 Candidate B 또는 추가 table/serving capability로 이동할 Trigger는 숫자가
아닌 조건으로 정의한다.

- proposed Gold freshness를 micro-batch cadence가 지속적으로 만족하지 못한다.
- late Event/window correction과 Sequence reconciliation이 지속적 keyed state를 요구한다.
- 발생 속도가 처리 속도를 넘어 backlog/lag가 누적된다.
- consumer failure 후 허용 recovery window 안에 period replay를 끝낼 수 없다.
- partition skew 또는 hot Store/Ingredient가 한 processing unit을 지배한다.
- multiple writer, correction, schema evolution 때문에 atomic table semantics가 필요하다.
- Gold API의 interactive response 또는 concurrent lookup이 analytical access path를 넘는다.

## 14. Decisions

### DECIDED (기존 Source Documents)

- PostgreSQL은 Operational Source of Truth다.
- Bronze는 raw duplicate/out-of-order arrival을 보존하며 공식 Analytical Replay Source다.
- Silver는 `event_id` Dedup과 business Sequence validation을 수행한다.
- Global ordering은 요구하지 않는다. Inventory stream은 `(store_id, ingredient_id)`,
  PO stream은 `purchase_order_id` 기준이다.
- Historical과 Realtime은 하나의 Canonical Timeline이다.
- Gold는 operational current inventory를 대체하지 않으며 materialized/rebuild 가능해야 한다.

### PROPOSED (이 문서의 Architecture Recommendation)

- 두 경로를 분리한다: NRT canonical/Gold processing과 Bronze 기반 batch/replay.
- 학습 목표를 포함한 구현 대상은 Candidate B로 한다.
- Bronze를 durable long-term raw replay boundary로 두고, transport retention만으로
  recovery를 해결하지 않는다.
- Gold는 Silver에서 재생성하는 materialized result로 제공한다.

## 15. Open Questions

- Kafka와 Kinesis 중 transport 선택, partition key와 retention 정책
- Flink 도입 형태 및 checkpoint/state backend/late Event policy
- Bronze/Silver physical storage, Parquet/table format 및 catalog 선택
- Gold serving store와 실제 interactive latency/concurrency 목표
- raw/fact/gold/anomaly retention 기간
- reference snapshot/version 식별 방식 및 Historical BOM/lead-time history 보강
- baseline Dataset의 logical schema, Gold horizon/window, stockout/recommendation 계산식
- monitoring/alerting 제품과 threshold

## 16. ADR에 넘길 항목

다음 ADR은 아래를 Requirement → Architecture Capability → Technology Choice로
추적해야 한다.

1. **Ingestion/Transport ADR:** A1, S1–S3의 durable ingestion, partition, lag/backpressure
2. **Stateful NRT Processing ADR:** A2–A4, S4–S5의 Dedup, Sequence, event-time/late Event,
   checkpoint/recovery
3. **Bronze/Silver Storage ADR:** A1/A5/A7의 raw retention, replay throughput, historical scan,
   schema evolution
4. **Gold Serving ADR:** A8의 Store Manager API/UI latest-result lookup
5. **Observability ADR:** A9의 freshness, latency, sequence anomaly, replay/failure visibility
6. **Reference Replay ADR:** A10의 snapshot/version 재현성과 Data Gap 보완 경로

각 ADR은 Current Scale Necessity, Scale-out Justification, Learning/Operational Value,
운영 복잡도와 비용을 함께 기록해야 한다. 제품 이름으로 시작하거나, Production 규모가
UNKNOWN인 값을 사실처럼 가정해서는 안 된다.
