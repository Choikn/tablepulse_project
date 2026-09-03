# Domain Event Simulator Plan

## 목표

Restaurant 도메인의 재현 가능한 Historical Event History와 Final Operational Snapshot을 만들고, Backend API를 호출하는 Realtime Producer를 제공한다.

Generator는 Operational Truth를 소유하지 않는다. Realtime Business Event는 Backend transaction/outbox가 생성한다.

## 현재 완료된 Generator 역할

```text
Deterministic Seed Generator
        ↓
Historical Simulator
        ├─ events.jsonl
        └─ snapshot.json

Realtime Producer
        ↓
FastAPI Backend API 호출
```

보장:

- deterministic seed/master data
- Historical virtual-time simulation
- Recipe/BOM 기반 inventory/procurement simulation
- Event Contract v1
- Historical Event History streaming materialization
- Final Operational Snapshot
- S3 Historical Bronze uploader
- Backend API 기반 Realtime traffic producer

## 현재 Data Platform 경계

현재 Target:

```text
Backend → Outbox → Publisher → Realtime Kinesis
                           ├─→ Firehose → S3 Bronze
                           └─→ Flink → DynamoDB Realtime State

S3 Bronze + Flink processing/state metadata
→ 5분 Reconciliation
→ PASS / FAIL
→ FAIL이면 Targeted Bronze recalculation
→ Settlement Kinesis
→ Flink correction

Historical events.jsonl
→ Historical Bronze
→ Silver

PostgreSQL Master
→ S3 Reference Snapshot

Silver + Reference Snapshot
→ Gold Baseline
```

Generator는 이 Data Platform을 직접 구현하지 않는다.

PostgreSQL은 Backend Operational DB와 Current Decision Data 역할을 유지하지만 5분 Reconciliation의 Settlement source가 아니다.

## Historical Publish Contract

한 Run:

```text
output/historical/<run_id>/
├─ events.jsonl
└─ snapshot.json
```

Uploader target:

```text
bronze/historical/run_id=<run_id>/event_type=<event_type>/year=YYYY/month=MM/day=DD/part-*.jsonl
bootstrap-snapshots/run_id=<run_id>/snapshot.json
bronze/historical/run_id=<run_id>/_SUCCESS
```

Uploader는 Event마다 `ingested_at`을 추가하되 local `events.jsonl` 원본은 수정하지 않는다.

## 유지할 불변 규칙

- Historical Event 전체를 PostgreSQL에 replay하여 bootstrap하지 않는다.
- `snapshot.json`은 one-time Operational Bootstrap input이다.
- Realtime Producer가 inventory/BOM/procurement state를 소유하지 않는다.
- `event_id`는 dedup identity다.
- `inventory_sequence`, `purchase_order_sequence`는 business ordering이다.
- Scenario와 Data Quality Corruption을 분리한다.
- 전체 Historical Event를 메모리에 materialize하지 않는다.

## 다음 Generator 작업

Generator 자체의 큰 Architecture 변경은 현재 필요하지 않다.

향후 Data Platform 작업에서 Generator 변경이 필요한 경우는 다음 정도다.

- Event Contract version 변경
- Historical Dataset 규모/Scenario 추가
- Reference/Master fixture 확장
- Batch/Realtime E2E용 deterministic test fixture 추가

Data Platform 구현 순서는 Linear Engineering Roadmap을 따르고, 기술 계약은 repository root의 `docs/data-processing/01~05`를 따른다.
