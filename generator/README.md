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
        ↓  Architecture target
Kinesis
├── Firehose → S3 Bronze
└── Managed Flink → DynamoDB Realtime Serving Projection

S3 Bronze → periodic batch → Silver/Gold
```

`Realtime Producer`는 Backend의 메뉴 판매 가능 여부를 조회하고 Order API를
호출하는 가상 customer client입니다. 자체 inventory나 procurement state를
갖지 않으며 Realtime Event는 Backend transaction/outbox가 생성합니다.

## 핵심 기능

### Generator

- deterministic Seed Generator와 2/10/100 Store world 생성
- Historical Simulator: Store lifecycle, traffic/menu demand, 계절성, Scenario
- Recipe/BOM 기반 Sales / Inventory / Procurement simulation
- streaming Historical Event History와 Final Operational Snapshot
- Backend API 기반 Realtime customer traffic producer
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

위 기본 명령은 `backend/examples/snapshot.json`을 사용합니다. Generator가 만든 특정
Historical run을 Backend의 초기 운영 상태로 사용하려면 해당 run의 `snapshot.json`을 명시해야
합니다.

```bash
(cd .. && \
  HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
  docker compose up --build -d)
```

Snapshot bootstrap은 PostgreSQL의 marker로 한 번만 적용됩니다. 이미 다른 Snapshot으로
bootstrap한 로컬 Compose DB라면 새 Snapshot을 적용하기 전에 아래 명령으로 volume을 초기화해야
합니다. 이 명령은 로컬 PostgreSQL 데이터를 삭제합니다.

```bash
(cd .. && docker compose down -v)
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

Historical Event History와 Final Snapshot을 함께 materialize하려면 dedicated runner를
사용합니다. Event는 메모리에 모으지 않고 `events.jsonl`로 한 줄씩 기록하며, Event
stream이 정상 종료된 경우에만 같은 run의 `snapshot.json`을 생성합니다.

```bash
uv run python -m scripts.run_historical
```

기본 출력은 다음과 같습니다. `run_id`를 지정하면 재현/추적하기 쉬우며, 같은
`run_id` 출력 경로가 이미 있으면 기존 결과에 append하지 않고 실패합니다.

```text
output/historical/<run_id>/
├── events.jsonl
└── snapshot.json
```

기간, seed, scenario, seed directory, output 경로를 명시할 수 있습니다.

```bash
uv run python -m scripts.run_historical \
  --run-id historical-20260902-110000 \
  --seed-dir /tmp/restaurant-seeds-100 \
  --start-at 2026-01-01T00:00:00+09:00 \
  --days 30 \
  --interval-minutes 5 \
  --scenario normal \
  --output-dir output/historical
```

`events.jsonl`은 향후 Historical Bronze bulk upload의 원본이고, `snapshot.json`은
동일 Historical Run 종료 시점의 Backend bootstrap 입력이다. Snapshot은 Event History를
포함하지 않는다. `MODE=historical uv run python -m app.main`은 실행 방법이 아니며,
`app.main`은 Realtime Producer entry point로 유지한다.

완료된 Historical run은 별도 publish script로 S3에 올린다. `.incomplete` directory는
publish할 수 없다. 로컬 `events.jsonl`은 producer-owned Canonical Event 원본으로
그대로 유지하며, uploader는 업로드용 임시 JSONL을 한 줄씩 만들어 모든 record에 같은
UTC `ingested_at`을 추가한 뒤 S3 Bronze object 하나로 업로드한다. `snapshot.json`은
변환하지 않고 별도 bootstrap object로 업로드한다.

```bash
uv run python -m scripts.upload_historical_run \
  --run-id historical-20260902-110000 \
  --bucket <bronze-bucket-name>
```

현재 Terraform에는 Bronze/bootstrap prefix가 아직 provision되지 않았으므로 script는 다음
run-scoped layout을 사용한다.

```text
s3://<bucket>/bronze/historical/<run_id>/events.jsonl
s3://<bucket>/bootstrap/historical/<run_id>/snapshot.json
s3://<bucket>/historical/<run_id>/_SUCCESS
```

`events.jsonl`은 S3 Bronze Event History의 입력이다. S3에 저장되는 Historical Event에는
uploader가 생성한 `ingested_at`이 있으며, 이는 Historical Event 발생 시각(`occurred_at`)이
아니라 Data Platform ingestion boundary를 통과한 시각이다. `snapshot.json`은 Event가 아니라
Backend PostgreSQL bootstrap artifact이며 Event prefix에 섞지 않는다. 두 artifact upload가
모두 성공한 뒤에만 `_SUCCESS`를 만든다. 이미 `_SUCCESS`가 있는 같은 `run_id`는 overwrite하지
않는다. AWS credential과 region은 boto3 default credential chain을 따르며, 필요하면
`--region`을 지정할 수 있다.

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

### Realtime Producer

`app.main`은 Backend API를 호출하는 Realtime Producer entry point입니다.

```bash
MODE=realtime \
BACKEND_URL=http://127.0.0.1:8000 \
SEED=42 \
uv run python -m app.main
```

실행 속도와 Backend request timeout을 조정할 수 있습니다.

```bash
RUN_ID=demo-001 \
MODE=realtime \
BACKEND_URL=http://127.0.0.1:8000 \
TIME_SCALE=10 \
REQUEST_TIMEOUT=5 \
SEED=42 \
uv run python -m app.main
```

Compose에서는 Backend가 healthy 상태가 된 뒤 Realtime Producer를 선택적으로
실행할 수 있습니다.

```bash
(cd .. && docker compose --profile realtime-producer up --build realtime-producer)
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
string으로 표현합니다. `schema_version`은 현재 `1.0`입니다. Contract freeze 전의
개발 단계에서는 required `source` 같은 schema 변경도 v1 안에서 적용합니다. 외부/운영
consumer와 Contract가 안정화된 뒤 breaking change가 발생하면 major version을 올립니다.

`source`는 Canonical Event를 최초 생성한 logical producer입니다. Historical Generator가
만든 모든 Event에는 `source="historical-generator"`이 들어가며, Realtime Backend Event는
`source="backend"`를 사용합니다. Kinesis, Firehose, S3는 transport/storage component이므로
`source` 값이 아닙니다.

## Scenario와 Corruption

Business Scenario는 정상 Event Contract를 유지하면서 특정 운영 조건을
재현합니다. 현재 `normal`, `demand_drop`, `demand_spike`, `stockout`,
`supplier_delay`, `temporary_closure`를 지원합니다.

Data Quality Corruption utility는 Historical/contract output의 downstream Reject
검증용이며 Realtime Producer 경로에는 적용되지 않습니다.

```text
Valid Domain Event
→ Contract Validation
→ Canonical Serialization
→ Optional Corruption
→ Writer
```

Corruption은 Domain Generator가 valid Event를 만든 뒤에만 적용합니다. disabled
상태에서는 정상 event sequence를 바꾸지 않습니다.

## 현재 아키텍처 경계

```text
Client
→ FastAPI Backend
→ PostgreSQL
→ Transactional Outbox
→ Outbox Worker
→ EventPublisher
→ Kinesis
  ├→ Firehose → S3 Bronze
  └→ Managed Flink → DynamoDB Realtime Serving Projection

S3 Bronze
→ periodic batch → Silver Iceberg → Gold Iceberg
```

현재 Architecture는 lightweight Realtime Projection, immutable Bronze, periodic batch
Silver/Gold, targeted settlement를 사용합니다. Generator의 Historical `events.jsonl`은
S3 Bronze bulk input이고 `snapshot.json`은 Backend bootstrap input입니다. Historical Event
전체를 PostgreSQL에 replay하여 bootstrap하지 않습니다. 자세한 기술 결정과 구현 상태는
[`../docs/data-platform-architecture-evaluation.md`](../docs/data-platform-architecture-evaluation.md)를
따릅니다.

Generator의 Kinesis Writer utility는 Realtime Producer 경로에서 사용되지
않습니다. Backend의 Outbox Worker/EventPublisher가 Kinesis transport 경계를 담당하며,
해당 infrastructure와 stream job은 아직 별도 구현 작업입니다.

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
