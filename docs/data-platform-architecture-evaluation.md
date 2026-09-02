# TABLEPULSE Data Platform Architecture Decision and Evaluation

## 1. 목적과 문서 역할

이 문서는 현재 선택한 Data Platform Architecture, 선택 근거, 대안과 trade-off를
기록한다. 논리적 책임·Grain·Dedup·Sequence는
[Logical Model](data-platform-logical-model.md), Column/validation은
[Canonical Schemas](data-platform-canonical-schemas.md), workload는
[Workload Requirements](data-platform-workload-requirements.md)가 Source of Truth다.

Git `docs/`는 코드와 함께 version control하는 technical Source of Truth다. Linear는
WHY, roadmap, issue tracking, 팀 실행 순서를 관리한다. 따라서 이 문서는 Linear 실행 계획을
복제하지 않고 requirement에서 Architecture capability와 기술 선택으로 이어지는 근거를
관리한다.

## 2. 현재 결정 상태

### DECIDED — Architecture target

```text
Historical Event History ────────────────────────────────┐
                                                        ▼
                                              S3 Bronze (raw, immutable)

Realtime Backend
  PostgreSQL Operational Source of Truth
        ↓ same DB transaction
  Transactional Outbox JSONB EventEnvelope
        ↓ Outbox Worker / Event Publisher
  Kinesis
     ├── Firehose → S3 Bronze
     └── Managed Flink → DynamoDB Realtime Serving Projection

S3 Bronze
  └── Athena / periodic batch transform → Silver Iceberg → Gold Iceberg

closed 5-minute ingest window + grace
  └── Bronze/Flink metadata comparison → Targeted Settlement
```

이 Architecture의 핵심은 **lightweight Realtime Projection + immutable Bronze + periodic
batch Silver/Gold + targeted settlement**다. Realtime과 batch가 동일 결과를 독립적으로
두 벌 계산하는 Classical Lambda Architecture는 아니다.

| Component | 책임 | 상태 |
| --- | --- | --- |
| PostgreSQL | 현재 운영 상태의 Source of Truth, Order/Inventory/PO transaction, Outbox | 구현됨 |
| Transactional Outbox | commit된 Canonical EventEnvelope JSONB 보존, at-least-once delivery | 구현됨 |
| Kinesis | Realtime Event transport, partition/lag boundary | Architecture 결정됨; repository resource 구현은 별도 작업 |
| Firehose → S3 Bronze | Realtime raw arrival 장기 보존 | Architecture 결정됨; repository resource 구현은 별도 작업 |
| Historical JSONL → S3 Bronze | Historical Event History bulk input; uploader가 ingestion metadata 추가 | local runner/S3 uploader 구현됨; 실제 AWS upload 검증은 별도 작업 |
| Managed Flink | realtime serving projection, correction state, Dedup/Sequence/window metadata | Architecture 결정됨; job 구현은 별도 작업 |
| DynamoDB | 최신 Store Manager serving projection | Architecture 결정됨; projection/API 구현은 별도 작업 |
| Athena batch transform | Bronze 기반 periodic analytical transformation | Architecture 결정됨; query/job 구현은 별도 작업 |
| Silver/Gold Iceberg | periodic authoritative Canonical Fact/Gold history | Architecture 결정됨; batch/table 구현은 별도 작업 |
| 5-minute reconciliation | Bronze와 Flink processing metadata 비교, targeted settlement trigger | Architecture 결정됨; job 구현은 별도 작업 |

Terraform directory에는 network/bootstrap 중심의 기반 모듈만 존재하며, 위 Data Platform
resources/job은 아직 provisioned 상태가 아니다. 이 표의 “결정됨”은 architecture
decision이지 배포 완료를 뜻하지 않는다.

## 3. 책임 경계와 정상 경로

```text
Backend transaction
  → outbox_events.payload (source="backend" 포함)
  → Outbox Worker rehydrate
  → Kinesis publish record + `ingested_at`
  ├→ Firehose / S3 Bronze: raw received history
  └→ Flink / DynamoDB: current serving projection

Historical Generator
  → events.jsonl (source="historical-generator")
  → Historical uploader + `ingested_at`
  → S3 Bronze bulk upload

S3 Bronze
  → Athena / periodic batch transform
  → Silver Iceberg Canonical Facts
  → Gold Iceberg authoritative analytical outputs
```

- PostgreSQL은 current operational truth다. Silver `remaining_quantity`, DynamoDB
  projection, Gold `observed_quantity`는 운영 DB를 대체하지 않는다.
- Bronze는 duplicate와 out-of-order arrival을 그대로 보존하는 공식 analytical replay
  source다. Bronze에서는 Dedup, reorder, join, business correction을 하지 않는다.
- Flink는 전체 Silver history를 저장하지 않는다. 최근 serving projection과 correction
  state, event-level Dedup, per-stream Sequence/window metadata를 관리한다.
- periodic batch가 Silver/Gold authoritative history를 만들고, Gold는 Store Manager의
  analytical/rebuild 결과다.
- `ingested_at`은 Canonical EventEnvelope field가 아니다. Realtime은 Outbox Worker가
  Kinesis publish 직전에 한 번 설정하고, Historical은 S3 uploader가 local JSONL을 Bronze
  upload artifact로 streaming 변환할 때 설정한다. Firehose/Flink는 이를 다시 만들지 않는다.

## 4. Event, lineage, ordering

shared package `contracts/restaurant-contract`가 Canonical Event Contract의 Source of Truth다.
현재 모든 Event Type(`order_created`, `inventory_consumed`, `purchase_order_created`,
`inventory_received`)은 다음 required Envelope field를 사용한다.

```text
schema_version, event_id, event_type, domain,
source, occurred_at, run_id, data
```

- 현재 `schema_version`은 `"1.0"`이다. Contract freeze 전에는 required field 변경을 v1
  안에서 정리할 수 있고, freeze 후 stable external consumer의 breaking change는 major
  version으로 올린다.
- `source`는 Canonical business Event를 처음 만든 logical producer이며
  `historical-generator` 또는 `backend`다. Kinesis, Firehose, S3, Flink는 `source`가
  아니라 transport/processing/storage metadata다.
- `event_id`는 at-least-once delivery의 duplicate identity다.
- `inventory_sequence`는 `(store_id, ingredient_id)` mutation order,
  `purchase_order_sequence`는 `purchase_order_id` lifecycle order다. Global ordering은
  요구하지 않는다.

Historical Event History와 Final Operational Snapshot은 분리한다. History는 Bronze/replay
입력이고 Snapshot은 PostgreSQL bootstrap 입력이다. Historical Event 전체를 PostgreSQL에
replay해 bootstrap하지 않는다.

## 5. Realtime, batch, reconciliation, recovery

### Realtime serving

Flink/DynamoDB projection의 target freshness는 **PROPOSED ≤5 min**이다. 이는 Production
SLA가 아니라 Store Manager의 최근 판매·소비·projection 조회를 위한 목표다.

### Authoritative batch

Silver Iceberg와 Gold Iceberg는 S3 Bronze를 입력으로 Athena/periodic batch transform에서
생성한다. 현재 목표 cadence는 하루 1~2회다. 따라서 “Silver ≤5 min”은 현재 Architecture의
requirement가 아니다.

### 5-minute reconciliation과 settlement

5-minute은 Silver/Gold 생성 주기가 아니다. closed 5-minute ingest window와 grace 뒤에
다음을 비교하는 correctness 검증 실행 경계다.

```text
Bronze: raw_count, unique_event_count, max_sequence
Flink:  accepted_count, rejected_count, duplicate_count,
        max_seen_sequence, last_contiguous_sequence, pending_gap_count
```

Realtime serving state는 개념적으로 다음과 같다.

```text
Current State = Settled Base + cutoff 이후 Live Delta
```

여기서 cutoff는 window timestamp가 아니라 inventory business stream의
`settled_sequence`다. reconciliation은 sequence cutoff를 검증하고 전진시키며, mismatch는
영향 stream/partition/window에 대한 targeted settlement로 처리한다.

Recovery 우선순위는 다음과 같다.

```text
Checkpoint Recovery
→ Targeted Settlement
→ Partition / Window Reprocess
→ Full Replay / Rebuild
```

Full replay는 정상적인 작은 mismatch의 기본 해결책이 아니다. transformation bug, data
correction, 장기 history rebuild에 Bronze를 직접 읽어 수행한다. replay는 Outbox나 normal
ingestion을 다시 호출하지 않는다.

## 6. Requirement traceability

| Requirement | Selected capability | 선택 근거 |
| --- | --- | --- |
| Raw/Reject 보존과 long replay | Firehose/Historical bulk → immutable S3 Bronze | at-least-once, duplicate, out-of-order 수신 사실 보존 |
| `event_id` Dedup | Flink state + batch idempotent transformation | Realtime duplicate와 replay duplicate를 분리 처리 |
| Sequence validation | keyed Flink state + batch validation | inventory/PO의 normal, gap, stale, conflict 관측 |
| Event-time window/late correction | Flink realtime metadata/projection + batch recomputation | 최근 sales/consumption serving과 authoritative recompute 분리 |
| Analytical rebuild | Bronze → Athena batch transform → Silver/Gold Iceberg | transport retention에 장기 복구를 의존하지 않음 |
| Interactive latest lookup | DynamoDB serving projection | analytical scan과 Store Manager serving 분리 |
| Historical scan/table history | Iceberg Silver/Gold | period/full rebuild와 long-range analysis |
| Observability | transport/Flink/Bronze/batch metadata와 anomaly | latency, freshness, duplicate/reject, gap, recovery 조사 |

## 7. Decision history — alternatives considered

### Candidate A — Bronze-first micro-batch + materialized Gold

현재 측정된 Historical 규모만 처리한다면 가장 단순한 대안이었다. Bronze replay와 batch
rebuild는 단순하지만 continuous keyed state, backpressure, checkpoint recovery, late Event
correction을 production-like하게 실습하기에는 약하다. 현재 프로젝트의 scale-out/failure
학습 목표 때문에 선택하지 않았다.

### Candidate B — durable stream + stateful processing + Bronze replay

현재 선택한 pattern이다. Kinesis/Flink는 S0 데이터량만으로 필수라고 판단한 것이 아니라,
event-time window, per-stream state, duplicate/out-of-order/late Event, checkpoint/recovery,
lag/backpressure라는 실제 requirement와 S1–S6 실습 목표를 함께 만족하기 위해 선택했다.

### Not selected / deferred

| 항목 | 상태 | 이유 |
| --- | --- | --- |
| Kafka | Not selected | 현재 managed transport는 Kinesis로 결정됨 |
| self-managed Flink | Not selected | Managed Flink를 선택해 cluster 운영 범위를 줄임 |
| Athena/Trino serving | Not selected | Store Manager latest lookup의 기본 serving path가 아님; ad-hoc/long scan 용도는 별도 결정 |
| dbt | Deferred | batch semantic transform/test 요구가 커질 때 재평가 |
| 별도 Redis/OpenSearch serving | Deferred | DynamoDB projection으로 latest lookup을 우선 충족; concurrency/SLA 근거가 생길 때 재평가 |

Iceberg, DynamoDB, Kinesis, Firehose, Managed Flink는 **Architecture DECIDED**다. 정확한
partition key, retention, checkpoint policy, table layout, alert threshold는 **OPEN**이며
implementation ADR에서 구체화한다.

## 8. Scale and failure evaluation

현재 측정값은 6개월 Historical 12,897 Events/2,190 Orders다. Production store count,
peak throughput, manager concurrency, exact SLA/retention은 UNKNOWN이다. S1 multi-store,
S2 high throughput, S3 processing pressure, S4 disorder, S5 failure/recovery, S6 historical
rebuild는 Production 수치를 주장하는 것이 아니라 scale-out 실습 시나리오다.

| 관점 | Selected Architecture의 대응 |
| --- | --- |
| Partition/parallelism | Kinesis partition과 Flink keyed state; hot store/ingredient skew를 관측 |
| Backpressure/lag | transport lag, Flink processing/backpressure, Bronze freshness로 탐지 |
| State/recovery | checkpoint recovery 후 sequence/duplicate metadata와 settlement 검증 |
| Replay throughput | Bronze 직접 period/full scan; transport retention과 독립 |
| Storage growth | immutable Bronze, columnar Iceberg tables, retention은 OPEN policy |
| Serving scaling | DynamoDB latest projection; query concurrency가 증가하면 capacity/partition design 재평가 |

## 9. OPEN implementation decisions and ADR handoff

다음은 Architecture 자체를 다시 OPEN으로 만드는 항목이 아니라 구현 ADR의 세부다.

1. Kinesis partition key, retention, producer retry/observability.
2. Firehose raw/reject representation, dynamic partition, delivery failure 처리.
3. Flink keyed state, checkpoint/state backend, late Event/grace, sink idempotency.
4. DynamoDB projection key, settled base/live delta representation, API access pattern.
5. Iceberg table layout, catalog, compaction, batch schedule, table retention.
6. reconciliation metadata contract, targeted settlement 범위, alert threshold.
7. reference snapshot/version publication과 Historical BOM/lead-time history Data Gap.

각 ADR은 Current Scale Necessity, Scale-out Justification, Learning/Operational Value,
failure recovery, cost/operational complexity를 함께 기록해야 한다.

## 10. Deferred work

이 문서는 application code, Flink job, AWS resource, S3 upload, Iceberg table, Gold API,
monitoring/alert implementation을 대신하지 않는다. Repository에는 아직 Data Platform
Terraform resources와 stream/batch jobs가 구현되지 않았으므로, 구현 작업은 이 문서의
responsibility와 OPEN ADR을 기준으로 별도 진행한다.
