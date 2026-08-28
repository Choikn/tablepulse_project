# Domain Event Simulator

Restaurant 도메인으로 시작한 Domain Event Simulator입니다. 재현 가능한
synthetic Historical data를 생성하고, 이를 실제 운영 상태를 소유하는 Backend의
bootstrap 기반으로 사용할 수 있습니다.

이 프로젝트는 Generator와 Operational Backend를 함께 제공합니다.

## 프로젝트 구성

```text
Deterministic Seed Generator
        ↓
Historical Simulator
        ├── Historical Event History
        └── Final Operational Snapshot
                ↓ bootstrap
FastAPI Backend
        ↓
PostgreSQL Operational Source of Truth
        ↓
Transactional Outbox
        ↓
Outbox Worker
        ↓
EventPublisher
        ↓
[Data Platform TBD]
```

`Realtime Pipeline Test Producer`는 위 운영 경로와 별개입니다. 개발,
contract, pipeline, load, fault-injection 테스트를 위해 synthetic realtime
event를 생성하지만, 실제 Restaurant 운영 데이터의 Source of Truth는 아닙니다.

## 핵심 기능

### Generator

- deterministic Seed Generator와 2/10/100 Store world 생성
- Historical Simulator: Store lifecycle, traffic/menu demand, 계절성, Scenario
- Recipe/BOM 기반 Sales / Inventory / Procurement simulation
- streaming Historical Event History와 Final Operational Snapshot
- Realtime Pipeline Test Producer
- JSON / Avro Event Contract, Serializer, Writer
- Business Scenario와 Data Quality Corruption

### Operational Backend

- FastAPI 기반 Store-scoped operational API
- Historical Snapshot → PostgreSQL bootstrap
- Order / Purchase Order / manual Receipt
- current `inventory` projection과 append-only `inventory_movements` ledger
- `Idempotency-Key` 기반 Order 재시도 보호
- Transactional Outbox와 Outbox Worker
- at-least-once Event delivery 및 `event_id` deduplication 경계
- Docker Compose E2E 및 restart persistence 검증

## 빠른 시작

Docker Compose로 PostgreSQL, bootstrap, Backend, Outbox Worker를 실행합니다.

```bash
(cd .. && docker compose up --build -d)

curl http://localhost:8000/healthz
```

PostgreSQL E2E 검증은 Order, idempotency replay, Receipt, outbox publish,
reconciliation, worker recovery, Backend/PostgreSQL restart를 확인합니다.

```bash
cd ../backend
uv run python scripts/verify_postgres_e2e.py
```

로그 확인:

```bash
(cd .. && docker compose logs -f backend)
(cd .. && docker compose logs -f outbox-worker)
```

로컬 상태를 의도적으로 초기화하려면 Compose volume을 제거합니다.

```bash
(cd .. && docker compose down -v)
```

## Generator 사용

### Seed 생성

현재 demo seed는 deterministic generator output입니다.

```bash
uv run python -m scripts.generate_restaurant_seeds \
  --stores 2 \
  --seed 42 \
  --output seeds/restaurant
```

큰 Store world는 repository demo data와 분리된 경로에 생성합니다.

```bash
uv run python -m scripts.generate_restaurant_seeds \
  --stores 100 \
  --seed 42 \
  --output /tmp/restaurant-seeds-100
```

### Historical Simulator 검증

Historical Simulator는 Generator의 핵심 기능입니다. virtual clock을 사용해
Event를 streaming 처리하며, 장기 실행에서도 전체 Event를 `list()`로 모으지
않습니다.

현재 dedicated Historical CLI runner는 없습니다. 따라서
`MODE=historical uv run python -m app.main`은 실행 방법이 아닙니다. 현재는
검증 script를 사용합니다.

```bash
uv run python -m scripts.verify_historical_long_run --months 12

uv run python -m scripts.verify_historical_scale \
  --seed-dir /tmp/restaurant-seeds-100 \
  --days 30 \
  --interval-minutes 5 \
  --traffic-rate-scale 0.01 \
  --snapshot /tmp/restaurant-snapshot.json
```

Historical stream을 끝까지 소비한 뒤에는 `snapshot.json`을 export할 수
있습니다. Snapshot은 EventEnvelope가 아닌 상태 export이며, 현재 inventory,
pending Purchase Order, effective inventory policy를 담습니다.

### Realtime Pipeline Test Producer

`app.main`은 Realtime Pipeline Test Producer entry point입니다.

```bash
MODE=realtime \
SERIALIZER=json \
WRITERS=stdout \
SEED=42 \
uv run python -m app.main
```

file writer 예시:

```bash
RUN_ID=demo-001 \
MODE=realtime \
SERIALIZER=json \
WRITERS=file \
LOG_FILE=/tmp/restaurant-events.jsonl \
SEED=42 \
uv run python -m app.main
```

Compose에서 Generator만 선택적으로 실행할 수도 있습니다. Generator는
Backend의 PostgreSQL 상태나 Snapshot을 공유·수정하지 않습니다.

```bash
(cd .. && docker compose --profile pipeline-test up --build generator)
```

## Event Contract

모든 Restaurant Event는 shared package
[`../contracts/restaurant-contract/`](../contracts/restaurant-contract/)의 EventEnvelope
v1을 사용합니다.

```text
schema_version
event_id
event_type
domain
occurred_at
run_id
data
```

지원 Event Type:

- `order_created`
- `inventory_consumed`
- `purchase_order_created`
- `inventory_received`

JSON은 디버깅과 local inspection용 기본 형식입니다. Avro는 local `.avsc`와
schemaless encoding을 사용하므로 consumer가 `domain + event_type`으로 schema를
선택해야 합니다. `Decimal`은 JSON/Avro 모두 precision 손실 없이 canonical
string으로 표현합니다. `schema_version`은 현재 `1.0`이며, 호환 가능한 optional
field 추가는 `1.x`, required field/type/의미 변경은 `2.0`으로 관리합니다.

## Scenario와 Corruption

Business Scenario는 정상 Event Contract를 유지하면서 특정 운영 조건을
재현합니다. 현재 `normal`, `demand_drop`, `demand_spike`, `stockout`,
`supplier_delay`, `temporary_closure`를 지원합니다.

Data Quality Corruption은 Business Scenario와 별개인 downstream Reject
pipeline 테스트용 fault injection입니다.

```text
Valid Domain Event
→ Contract Validation
→ Canonical Serialization
→ Optional Corruption
→ Writer
```

Corruption은 Domain Generator가 valid Event를 만든 뒤에만 적용합니다. disabled
상태에서는 정상 event sequence를 바꾸지 않습니다.

예시:

```bash
MODE=realtime \
SCENARIO=demand_spike \
SERIALIZER=json \
WRITERS=stdout \
SEED=42 \
CORRUPTION_RATE=0.10 \
CORRUPTION_TYPES=wrong_type,invalid_menu_id \
uv run python -m app.main
```

## 현재 아키텍처 경계

```text
Client
→ FastAPI Backend
→ PostgreSQL
→ Transactional Outbox
→ Outbox Worker
→ EventPublisher
→ [Data Platform TBD]
```

EventPublisher 이후의 데이터 플랫폼 아키텍처는 아직 확정되지 않았습니다.
Kinesis, Firehose, Flink, S3, Iceberg, Glue 등의 후속 데이터 플랫폼 기술과
구현 순서는 아직 결정되지 않았으며 PLAN.md에서 관리합니다.

Generator의 Kinesis Writer는 Realtime Pipeline Test Producer의 선택적 테스트용
Writer capability입니다. Backend EventPublisher 이후 transport가 Kinesis로
결정되었다는 의미는 아닙니다.

선택적 Kinesis Pipeline Test 예시:

```bash
MODE=realtime \
SERIALIZER=avro \
WRITERS=kinesis \
AWS_REGION=your-region \
KINESIS_STREAM_NAME=your-stream \
SEED=42 \
uv run python -m app.main
```

## 재현성

Generator는 다음 입력이 같으면 가능한 한 같은 결과를 재생성합니다.

```text
Seed + Master Data + Scenario + Simulation Time + Traffic/Menu Profile
```

Realtime wall-clock 실행은 Historical과 같은 전체 Event sequence replay를
보장하지 않습니다. 다만 고정된 simulation time, seed, profile, call order에서
Domain random 선택은 재현 가능합니다.

## 프로젝트 문서

- [PLAN.md](PLAN.md): 현재 완료 상태, 다음 설계 단계, 후보 roadmap
- [AGENTS.md](AGENTS.md): AI Coding Agent가 따라야 하는 architecture와
  engineering invariant
