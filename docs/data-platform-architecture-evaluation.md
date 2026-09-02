# TABLEPULSE Data Platform Architecture Decision and Evaluation

## 1. 목적과 문서 역할

이 문서는 현재 선택한 Data Platform Architecture, 선택 근거, 대안과 trade-off를
기록한다. 논리적 책임·Grain·Dedup·Sequence는
[Logical Model](data-platform-logical-model.md), Column/validation은
[Canonical Schemas](data-platform-canonical-schemas.md), storage/partition/key는
[Storage Layout](data-platform-storage-layout.md), workload는
[Workload Requirements](data-platform-workload-requirements.md)가 Source of Truth다.

Git `docs/`는 코드와 함께 version control하는 technical Source of Truth다. Linear는
WHY, roadmap, issue tracking, 팀 실행 순서를 관리한다. GitHub Issue는 PR/code 작업을 추적하는
mirror이며 상세 기술 계약을 별도로 복제하지 않는다. 따라서 이 문서는 Linear 실행 계획이나
Issue description을 복제하지 않고 requirement에서 Architecture capability와 기술 선택으로
이어지는 근거를 관리한다.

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
| Kinesis | Realtime Event transport, partition/lag boundary | 구현됨/검증 진행 |
| Firehose → S3 Bronze | Realtime raw arrival 장기 보존 | 구현됨/검증 진행 |
| Historical JSONL → S3 Bronze | Historical Event History bulk input; uploader가 ingestion metadata 추가 | local runner 구현됨; S3 uploader 검증 진행 |
| Managed Flink | realtime serving projection, correction state, Dedup/Sequence/window metadata | Architecture 결정됨; job 구현 진행 대상 |
| DynamoDB | 최신 Store Manager serving projection | Architecture 결정됨; projection/API 구현 진행 대상 |
| Athena batch transform | Bronze 기반 periodic analytical transformation | Architecture 결정됨; smoke/정식 batch 구현 진행 대상 |
| Silver/Gold Iceberg | periodic authoritative Canonical Fact/Gold history | Architecture 결정됨; batch/table 구현 진행 대상 |
| 5-minute reconciliation | Bronze와 Flink processing metadata 비교, targeted settlement trigger | Architecture 결정됨; job 구현 진행 대상 |

“결정됨”은 architecture decision이며 배포 완료와 동일한 의미가 아니다.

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
  → Gold Iceberg historical baseline / analytical outputs
```

- PostgreSQL은 current operational truth다. Silver observation, DynamoDB projection, Gold analytical result는 운영 DB를 대체하지 않는다.
- Bronze는 duplicate와 out-of-order arrival을 그대로 보존하는 공식 analytical replay source다. Bronze에서는 Dedup, reorder, join, business correction을 하지 않는다.
- Flink는 전체 Silver history를 저장하지 않는다. 최근 serving projection과 correction state, event-level Dedup, per-stream Sequence/window metadata를 관리한다.
- periodic batch가 Silver/Gold authoritative analytical history를 만든다.
- 최종 Forecast/Risk/Recommendation은 Gold에 고정하지 않고 Decision Layer가 realtime primitive + baseline + Operational Reference를 결합한다.
- `ingested_at`은 Canonical EventEnvelope field가 아니다. Realtime은 Outbox Worker가 Kinesis publish 직전에 한 번 설정하고, Historical은 S3 uploader가 local JSONL을 Bronze upload artifact로 streaming 변환할 때 설정한다. Firehose/Flink는 이를 다시 만들지 않는다.

## 4. Event, lineage, ordering

shared package `contracts/restaurant-contract`가 Canonical Event Contract의 Source of Truth다.
현재 모든 Event Type(`order_created`, `inventory_consumed`, `purchase_order_created`,
`inventory_received`)은 다음 required Envelope field를 사용한다.

```text
schema_version, event_id, event_type, domain,
source, occurred_at, run_id, data
```

- 현재 `schema_version`은 `"1.0"`이다.
- `source`는 Canonical business Event를 처음 만든 logical producer이며 `historical-generator` 또는 `backend`다.
- Kinesis, Firehose, S3, Flink는 `source`가 아니라 transport/processing/storage metadata다.
- `event_id`는 at-least-once delivery의 duplicate identity다.
- `inventory_sequence`는 `(store_id, ingredient_id)` mutation order,
  `purchase_order_sequence`는 `purchase_order_id` lifecycle order다.
- Global ordering은 요구하지 않는다.

Historical Event History와 Final Operational Snapshot은 분리한다. History는 Bronze/replay 입력이고 Snapshot은 PostgreSQL bootstrap 입력이다. Historical Event 전체를 PostgreSQL에 replay해 bootstrap하지 않는다.

## 5. Realtime, batch, reconciliation, recovery

### Realtime serving

Flink/DynamoDB projection은 초/분 단위 최신 primitive를 제공한다. 정확한 Production SLA는 운영 환경이 확정되기 전까지 config/measurement 대상으로 둔다.

### Authoritative batch

Silver Iceberg와 Gold Iceberg는 S3 Bronze를 입력으로 Athena/periodic batch transform에서 생성한다. 현재 목표 cadence는 하루 1~2회다. 5-minute은 Silver/Gold 생성 주기가 아니다.

### 5-minute reconciliation과 settlement

5-minute은 closed ingest window + grace 뒤의 correctness 검증 실행 경계다.

```text
Bronze: raw_record_count
Flink: input_record_count + processing accounting
Sequence: cumulative last_contiguous_sequence / unresolved gap state
```

Realtime serving state는 개념적으로 다음과 같다.

```text
Current State = Settled Base + cutoff 이후 Live Delta
```

cutoff는 window timestamp가 아니라 inventory business stream의 `settled_sequence`다.

Recovery 우선순위:

```text
Checkpoint Recovery
→ Targeted Settlement
→ Partition / Window Reprocess
→ Full Replay / Rebuild
```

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
| Current decision | Decision Service | realtime primitive + historical baseline + Operational Reference 결합 |
| Observability | transport/Flink/Bronze/batch metadata와 anomaly | latency, freshness, duplicate/reject, gap, recovery 조사 |

## 7. Decision history — alternatives considered

### Candidate A — Bronze-first micro-batch + materialized Gold

현재 측정된 Historical 규모만 처리한다면 가장 단순한 대안이었다. Bronze replay와 batch rebuild는 단순하지만 continuous keyed state, backpressure, checkpoint recovery, late Event correction을 production-like하게 실습하기에는 약하다.

### Candidate B — durable stream + stateful processing + Bronze replay

현재 선택한 pattern이다. Kinesis/Flink는 데이터량만으로 필수라고 판단한 것이 아니라 event-time window, per-stream state, duplicate/out-of-order/late Event, checkpoint/recovery, lag/backpressure라는 요구와 운영/장애복구 학습 목표를 함께 만족하기 위해 선택했다.

### Not selected / deferred

| 항목 | 상태 | 이유 |
| --- | --- | --- |
| Kafka | Not selected | 현재 managed transport는 Kinesis로 결정됨 |
| self-managed Flink | Not selected | Managed Flink를 선택해 cluster 운영 범위를 줄임 |
| Athena/Trino serving | Not selected | Store Manager latest lookup 기본 serving path가 아님 |
| dbt | Deferred | batch semantic transform/test 요구가 커질 때 재평가 |
| 별도 Redis/OpenSearch serving | Deferred | DynamoDB projection으로 latest lookup을 우선 충족 |

## 8. Scale and failure evaluation

현재 Historical 측정값은 Production capacity requirement가 아니라 개발/실험 baseline이다. Production store count, peak throughput, manager concurrency, exact SLA/retention은 별도 측정으로 확정한다.

| 관점 | Selected Architecture의 대응 |
| --- | --- |
| Partition/parallelism | Kinesis partition과 Flink keyed state; hot stream skew 관측 |
| Backpressure/lag | transport lag, Flink processing/backpressure, Bronze freshness 탐지 |
| State/recovery | checkpoint recovery 후 sequence/duplicate metadata와 settlement 검증 |
| Replay throughput | Bronze 직접 period/full scan; transport retention과 독립 |
| Storage growth | immutable Bronze, columnar Iceberg tables |
| Serving scaling | DynamoDB latest projection; access pattern/capacity는 실제 부하로 조정 |

## 9. OPEN implementation decisions and ADR handoff

다음은 Architecture 자체를 다시 OPEN으로 만드는 항목이 아니라 구현 ADR의 세부다.

1. Kinesis partition key, retention, producer retry/observability.
2. Firehose raw/reject representation, dynamic partition, delivery failure 처리.
3. Flink keyed state, checkpoint/state backend, late Event/grace, sink idempotency.
4. DynamoDB projection key, settled base/live delta representation, API access pattern.
5. Iceberg table layout, catalog, compaction, batch schedule, table retention.
6. reconciliation metadata contract, targeted settlement 범위, alert threshold.
7. reference snapshot/version publication과 Historical BOM/lead-time history Data Gap.

Storage/key/partition 상세 결정은 [`data-platform-storage-layout.md`](data-platform-storage-layout.md)에 반영하고, 다른 technical contract도 해당 Git 문서에 반영한다.

## 10. Deferred work

이 문서는 application code, Flink job, AWS resource, S3 upload, Iceberg table, Decision API, monitoring/alert implementation을 대신하지 않는다. 구현 작업은 Linear Issue로 추적하고 상세 기술 계약은 Git docs/code를 따른다.
