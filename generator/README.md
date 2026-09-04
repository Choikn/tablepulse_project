# Domain Event Simulator

Restaurant 도메인의 재현 가능한 Historical Event History와 Final Operational Snapshot을 생성한다.

Generator는 Realtime Operational Truth를 소유하지 않는다. Realtime에서는 Backend API를 호출하는 가상 customer traffic client 역할만 한다.

## 구성

```text
Deterministic Seed Generator
        ↓
Historical Simulator
        ├─ events.jsonl
        └─ snapshot.json

Realtime Producer
        ↓
FastAPI Backend
```

## Historical Run

실행:

```bash
cd generator
uv run python -m scripts.run_historical --run-id=20260801-34 --days=34 --start-at=2026-08-01T00:00:00+09:00 --interval-minutes=1
```

출력:

```text
output/historical/<run_id>/
├─ events.jsonl
└─ snapshot.json
```

`events.jsonl`은 Canonical Event History이며 `snapshot.json`은 동일 Run 종료 시점의 Operational Bootstrap State다.

Historical Event 전체를 PostgreSQL에 replay해서 현재 상태를 만들지 않는다.

## Historical Bronze Upload

```bash
uv run python -m scripts.upload_historical_run \
  --run-id <run_id> \
  --bucket <lake-bucket>
```

현재 uploader 구현은 `events.jsonl`을 streaming read하고 `event_type + occurred_at date`로 partition한다.

```text
bronze/historical/
run_id=<run_id>/
event_type=<event_type>/
year=YYYY/month=MM/day=DD/
part-*.jsonl
```

각 Event에는 upload boundary의 `ingested_at`을 추가한다. local `events.jsonl` 원본은 수정하지 않는다.

완료 marker:

```text
bronze/historical/run_id=<run_id>/_SUCCESS
```

Snapshot:

```text
bootstrap-snapshots/run_id=<run_id>/snapshot.json
```

같은 Run을 기본적으로 overwrite하지 않는다.

## Realtime Producer

Realtime Producer는 Backend API를 호출한다.

```bash
MODE=realtime \
BACKEND_URL=http://127.0.0.1:8000 \
SEED=42 \
uv run python -m app.main
```

Producer가 inventory 차감, procurement, receipt, Event Outbox를 직접 소유하지 않는다.

```text
Realtime Producer
→ FastAPI Backend
→ PostgreSQL transaction
→ Outbox
→ Event Publisher
```

### Realtime Master Data 경계

Historical Simulator는 재현 가능한 simulation input으로 `generator/seeds/restaurant`를
사용한다. 반면 배포된 Realtime Producer는 Generator seed를 runtime source로 사용하지
않는다. Stable Master Data의 Operational Source of Truth는 PostgreSQL이며, Producer는
Backend의 read-only reference API를 통해 이를 읽는다.

```text
PostgreSQL Master
→ Backend
→ Realtime Master Data reference
→ Realtime Producer startup cache
```

주문 시점에는 위 reference와 별도로 Backend availability API를 조회한다.

```text
Realtime Producer
→ GET Master Data reference (startup)
→ GET menu availability (order attempt)
→ POST order
```

Realtime Producer image에는 `generator/seeds`를 포함하지 않는다.

## Event Contract

Shared package:

```text
../contracts/restaurant-contract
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

Event Type:

```text
order_created
inventory_consumed
purchase_order_created
inventory_received
```

Historical Generator Event의 `source`는 `historical-generator`다.

`ingested_at`은 EventEnvelope field가 아니라 Data Platform ingestion metadata다.

Decimal quantity는 precision 손실을 피하기 위해 canonical string representation을 유지한다.

## Seed / Reproducibility

동일한 다음 입력은 가능한 한 같은 결과를 재생성해야 한다.

```text
Seed
+ Master Data
+ Scenario
+ Simulation Time
+ Traffic/Menu Profile
```

Historical simulation은 virtual time을 사용하고 전체 Event History를 메모리에 materialize하지 않는다.

## Scenario / Corruption

Scenario는 valid business condition을 만든다.

Corruption은 valid Event 생성 이후 downstream reject/recovery 테스트를 위한 fault injection이다.

두 책임을 섞지 않는다.

## Data Platform 경계

```text
Historical events.jsonl
→ S3 Bronze
→ Silver Facts
→ Gold Baseline

Realtime Backend Events
→ Kinesis
├─ Firehose → S3 Bronze
└─ Flink → DynamoDB Realtime State
```

5분 Reconciliation/Settlement는 Generator 책임이 아니다.

자세한 기술 계약:

- [Event / Bronze](../docs/data-processing/01-event-bronze.md)
- [Silver](../docs/data-processing/02-bronze-to-silver.md)
- [Reference / Gold](../docs/data-processing/03-reference-and-gold.md)
- [Realtime / Reconciliation](../docs/data-processing/04-realtime-processing.md)
- [Storage Layout](../docs/data-platform-storage-layout.md)

## 프로젝트 문서

- [PLAN.md](PLAN.md)
- [AGENTS.md](AGENTS.md)
