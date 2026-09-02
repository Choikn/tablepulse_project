# Restaurant Operational Backend

이 Backend는 Restaurant의 실제 realtime operational system입니다. Generator가
만든 Historical Event History 전체를 OLTP에 재생하지 않고, deterministic Master
Data와 Historical Snapshot을 사용해 현재 운영 상태를 bootstrap합니다.

## 현재 아키텍처

```text
Historical Snapshot
        ↓ bootstrap
FastAPI Backend
        ↓
PostgreSQL Operational Source of Truth
        ├── inventory
        ├── inventory_movements
        ├── orders
        ├── purchase_orders
        ├── idempotency_requests
        └── outbox_events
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

Seed JSON은 Historical Generator의 입력이자 PostgreSQL Master bootstrap source입니다.
PostgreSQL mode의 Backend는 Stable Master Data를 JSON에서 직접 읽지 않고 DB Master
table에서 조회합니다. Historical Snapshot은 one-time operational-state bootstrap input이며
runtime Source of Truth가 아닙니다. bootstrap 이후에는 PostgreSQL만 운영 상태를 소유하며
Snapshot을 재적용하지 않습니다.

## Persistence mode

### PostgreSQL mode

`PERSISTENCE_BACKEND=postgres`는 현재 운영 mode입니다.

- PostgreSQL이 유일한 Operational Source of Truth
- DB transaction과 inventory row locking
- `Idempotency-Key` 기반 Order 재시도 보호
- current `inventory` projection과 `inventory_movements` ledger
- Transactional Outbox와 별도 Outbox Worker
- at-least-once Event delivery

PostgreSQL mode에서는 FileRuntimeStore와 혼합 read/write 또는 dual-write를 하지
않습니다.

### File mode

`PERSISTENCE_BACKEND=file`은 local/reference MVP로 유지됩니다.

- `FileRuntimeStore`, single process, single Uvicorn worker
- commit 이후 `EventPublisher` 호출
- persistent `Idempotency-Key` 없음
- State와 external Event publish의 atomicity 없음

위 한계는 **File mode 한정**입니다. PostgreSQL mode는 Business State,
inventory movement, outbox record를 같은 DB transaction으로 commit합니다.

## API

| Endpoint | 역할 |
| --- | --- |
| `GET /healthz` | Backend와 operational state readiness 확인 |
| `GET /stores/{store_id}/inventory` | 현재 Store inventory 조회 |
| `GET /stores/{store_id}/menu-availability` | 메뉴 1 serving 판매 가능 여부 조회 |
| `GET /stores/{store_id}/purchase-orders` | 해당 Store의 Purchase Order 조회 |
| `POST /stores/{store_id}/orders` | Order, inventory consumption, reorder 처리 |
| `POST /stores/{store_id}/purchase-orders/{purchase_order_id}/receive` | full manual receipt 처리 |

Store-scoped API는 Store 존재 여부, `is_active`, operational initialization
상태를 검증합니다. 주요 오류는 `404 STORE_NOT_FOUND`, `409 STORE_INACTIVE`,
`409 STORE_NOT_INITIALIZED`입니다. `NOT_INITIALIZED` Store에는 Seed inventory를
자동 fallback하지 않습니다.

## Inventory, movement, outbox

| Record | 책임 |
| --- | --- |
| `inventory` | 주문 가능 여부와 운영 검증에 쓰는 현재 balance / projection |
| `inventory_movements` | append-only audit / reconciliation ledger |
| `outbox_events` | 외부 Event delivery를 위한 durable record |

주문과 availability의 hot path는 `inventory.quantity`를 사용합니다.
`SUM(inventory_movements.quantity_delta)`로 현재 재고를 매 요청마다 재계산하지
않습니다.

```text
SUM(inventory_movements.quantity_delta) = inventory.quantity
```

현재 movement type은 `OPENING_BALANCE`, `SALE_CONSUMPTION`, `RECEIPT`입니다.
`OPENING_BALANCE`는 Historical Snapshot bootstrap ledger 초기화 기록이며 external
`inventory_received` Event가 아닙니다.

## PostgreSQL Order transaction

`POST /stores/{store_id}/orders`는 하나 이상의 distinct `items[]`를 받습니다.

```text
Store / 모든 Menu / BOM 검증
→ 모든 OrderItem BOM을 ingredient별로 합산하고 필요한 inventory row를 ingredient_id 오름차순으로 FOR UPDATE
→ 전체 재고 검증
→ inventory 감소
→ Order INSERT
→ ingredient별 SALE_CONSUMPTION movement INSERT
→ reorder policy 평가 및 필요 시 Purchase Order INSERT
→ Contract v1 outbox INSERT
→ COMMIT
```

여러 ingredient가 필요한 Order도 deterministic lock ordering을 사용합니다.
하나라도 부족하면 `409 INSUFFICIENT_INVENTORY`를 반환하고 inventory, Order,
movement, PO, outbox record 전체를 rollback합니다. 자동 Purchase Order 생성은
inventory를 증가시키지 않습니다. 같은 `(store_id, ingredient_id)`의 `ORDERED`
PO는 중복 자동 발주를 막습니다.

## Receipt transaction

`POST /stores/{store_id}/purchase-orders/{purchase_order_id}/receive`는 request
body 없이 `ordered_quantity` 전량을 입고합니다.

```text
Store / PO scope 검증
→ Purchase Order FOR UPDATE
→ ORDERED 검증
→ inventory FOR UPDATE
→ inventory 증가
→ RECEIPT movement INSERT
→ PO를 RECEIVED로 변경
→ inventory_received outbox INSERT
→ COMMIT
```

- full receipt만 지원합니다.
- `expected_at`은 ETA이므로 early receipt를 허용합니다.
- 이미 `RECEIVED`인 PO는 `409 PURCHASE_ORDER_ALREADY_RECEIVED`입니다.
- 동시 receipt 요청도 한 번만 inventory와 movement에 반영됩니다.
- 다른 Store scope의 PO는 `404 PURCHASE_ORDER_NOT_FOUND`로 숨깁니다.

## Idempotency-Key

PostgreSQL mode의 Order API는 optional `Idempotency-Key` header를 지원합니다.
key는 Store scope이며 request fingerprint는 `items[]`의 canonical
representation으로 생성합니다.

- 같은 key와 같은 request: 기존 Order 결과를 replay
- 같은 key와 다른 request: `409 IDEMPOTENCY_KEY_REUSED`
- validation / inventory 부족 / transaction 실패: reservation도 rollback

성공 replay는 inventory, movement, PO, outbox record를 다시 만들지 않습니다.
File mode는 기존 동작 호환을 위해 이 header를 무시합니다. Receipt에는
`Idempotency-Key`를 사용하지 않으며 PO row lock과 `RECEIVED` 상태가 중복
receipt를 막습니다.

## Transactional Outbox

PostgreSQL mode의 Order와 Receipt는 Business State, inventory movement,
normalized EventEnvelope v1 JSONB payload를 같은 DB transaction에서 commit합니다.
mutation service는 `EventPublisher`를 직접 호출하지 않습니다.

Order Event 순서:

```text
order_created
→ inventory_consumed (ingredient_id ASC)
→ purchase_order_created (PO가 생성된 경우)
```

Receipt Event는 `inventory_received`입니다. 각 outbox payload는 shared
`restaurant-contract`의 Contract v1 EventEnvelope이므로 worker가 domain entity를
다시 조회하거나 Event를 재조립하지 않아도 됩니다.

모든 Backend EventEnvelope의 `source`는 `backend`입니다. 이는 Canonical Event를 처음
만든 logical producer를 뜻하며, Kinesis·Firehose·S3 같은 transport/storage component나
`RUN_ID` 실행 lineage와는 다른 책임입니다.

## Outbox Worker와 delivery semantics

Outbox Worker는 FastAPI process와 별도로 동작합니다.

```text
claim → publish → success/failure 상태 기록
```

`published_at IS NULL`, `available_at <= now()`, 만료되었거나 없는 lease 조건의
row를 `FOR UPDATE SKIP LOCKED`로 batch claim합니다. lease를 먼저 commit하고 DB
lock을 잡은 채 외부 publisher를 호출하지 않습니다.

- 성공: `published_at` 기록, lease 해제, `last_error` 제거
- 실패: `attempt_count` 증가, `last_error` 저장, bounded exponential backoff로
  `available_at` 갱신, lease 해제

delivery 보장은 **at-least-once**입니다. publish 성공 후 `published_at` 기록 전에
worker가 종료되면 동일 `event_id`가 다시 전달될 수 있습니다. downstream consumer는
`event_id`를 deduplication identity로 사용해야 합니다. exactly-once delivery를
주장하지 않습니다.

Outbox JSONB payload는 producer-owned Canonical EventEnvelope만 보존하며
`ingested_at`을 저장하지 않습니다. Worker가 Data Platform publish record를 만들 때 UTC
`ingested_at`을 설정합니다. 이 값은 `outbox_events.created_at`과 다릅니다.

```text
occurred_at          = business Event 발생 시각
outbox_events.created_at = Backend transaction에서 Outbox row를 만든 시각
ingested_at          = Worker가 Kinesis publish record를 만든 시각
processed_at         = Flink 또는 downstream processing 시각
```

publish retry에서는 같은 `event_id`를 유지하고 각 publish attempt의 `ingested_at`을 새로
생성합니다. 현재 repository에는 Kinesis publisher/resource가 아직 구현되지 않았고,
File publisher는 같은 transport record shape을 local 검증용으로 사용합니다.

## Bootstrap

```text
Alembic migration
→ Stable Master Seed idempotent bootstrap
→ Historical Snapshot 1.1 one-time import
→ bootstrap marker 기록
```

Stable Master Seed의 `areas`, `stores`, `menus`, `store_menus`, `ingredients`,
`recipes`, `suppliers`는 PostgreSQL Master table에 적재됩니다. PostgreSQL mode의
Backend는 주문 검증, 메뉴 가용성, BOM, Supplier 관계를 이 table에서 읽습니다.
`supplier_lead_times.json`은 이번 범위에서 policy input으로 유지하며,
`initial_inventory.json`과 `reorder_policies.json`은 Master bootstrap이 아니라
Historical Snapshot operational-state bootstrap 경로를 유지합니다.

Snapshot에 operational state가 없는 Store는 `NOT_INITIALIZED`가 됩니다. Seed
inventory fallback은 만들지 않습니다. bootstrap marker가 존재하면 restart나
bootstrap command 재실행 후에도 Snapshot을 재적용하지 않습니다.

Compose 외부 bootstrap 예시:

```bash
cd backend
DATABASE_URL=postgresql+psycopg://restaurant:restaurant@localhost:5432/restaurant \
MASTER_DATA_DIR=../generator/seeds/restaurant \
SNAPSHOT_PATH=/path/to/snapshot.json \
uv run python scripts/bootstrap_postgres.py
```

Compose에서는 기본 예제 Snapshot을 사용합니다. 생성한 Historical run을 선택하려면
다음처럼 `HISTORICAL_SNAPSHOT_PATH`를 명시합니다.

```bash
HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
docker compose up --build -d
```

## 로컬 실행과 검증

repository root에서 기본 PostgreSQL stack을 실행합니다.

```text
postgres → bootstrap → backend
                     → outbox-worker
```

```bash
docker compose up --build -d
curl http://localhost:8000/healthz
```

E2E 검증:

```bash
cd backend
uv run python scripts/verify_postgres_e2e.py
```

이 script는 bootstrap, Order, `Idempotency-Key` replay, Receipt, outbox publish,
reconciliation, pending-event worker recovery, Backend/PostgreSQL restart를
확인합니다.

상태 초기화:

```bash
docker compose down -v
```

Outbox Worker one-shot 예시:

```bash
cd backend
DATABASE_URL=postgresql+psycopg://restaurant:restaurant@localhost:5432/restaurant \
EVENT_PUBLISHER=file \
EVENT_LOG_FILE=/tmp/restaurant-events.jsonl \
uv run python scripts/run_outbox_worker.py --once
```

## Configuration

| 변수 | 적용 mode | 설명 |
| --- | --- | --- |
| `PERSISTENCE_BACKEND` | 전체 | `file` 또는 `postgres` |
| `DATABASE_URL` | PostgreSQL | postgres mode에서 필수인 연결 문자열 |
| `MASTER_DATA_DIR` | file / PostgreSQL bootstrap | 읽기 전용 Master Seed directory. PostgreSQL runtime은 `supplier_lead_times.json`만 여기서 읽고 Stable Master는 DB에서 조회 |
| `SNAPSHOT_PATH` | file / bootstrap | Historical Snapshot 1.1 input |
| `RUNTIME_STATE_PATH` | file | mutable `runtime_state.json` 경로 |
| `BOOTSTRAP_MODE` | file | 현재 `if_empty`만 지원 |
| `TIMEZONE` | 전체 | operational transaction timezone |
| `RUN_ID` | 전체 | Backend EventEnvelope `run_id` 실행 lineage |
| `EVENT_PUBLISHER` | file mode / worker | `memory` 또는 `file` |
| `EVENT_LOG_FILE` | file publisher | `EVENT_PUBLISHER=file`일 때 필수 |
| `OUTBOX_WORKER_ID` | worker | worker lease 식별자 |

Backend의 operator-facing log와 Outbox retry 시각은 host/container timezone과 무관하게
`Asia/Seoul`로 출력한다. 이는 표시 규칙이며 DB lease/retry, `ingested_at` 등 내부 instant의
UTC semantics를 바꾸지 않는다.

## 보장과 한계

### PostgreSQL mode가 보장하는 것

- DB transaction atomicity와 deterministic row locking
- 테스트된 동시성 조건에서 oversell 방지
- Order `Idempotency-Key` replay protection
- movement reconciliation과 State + Outbox atomicity
- worker lease recovery와 at-least-once delivery
- PostgreSQL volume 기반 restart persistence

### 현재 보장하지 않는 것

- exactly-once delivery
- downstream deduplication 구현
- EventPublisher 이후 Data Platform transport
- production HA, backup/restore automation, DLQ
- Authentication / Authorization
- 범용 WMS/ERP workflow

File mode의 single-process 제약과 post-commit publisher failure 한계는 위
PostgreSQL mode 보장에 포함되지 않습니다.

## 데이터 플랫폼 경계와 관련 문서

```text
FastAPI → PostgreSQL → Transactional Outbox → Outbox Worker
→ EventPublisher → Kinesis → Firehose/S3 Bronze 및 Flink/DynamoDB
```

Kinesis, Firehose, Flink, DynamoDB, S3 batch resource/job은 Architecture 결정 상태이며
repository에는 아직 별도 implementation/provisioning 작업으로 남아 있습니다. 현재 Backend가
구현하는 범위는 Outbox와 publish representation 경계까지입니다.

- [전체 프로젝트 README](../README.md)
- [Data Platform 논리 모델](../docs/data-platform-logical-model.md): Event와 분석 계층의 책임 경계
- [Data Platform Architecture Decision](../docs/data-platform-architecture-evaluation.md): Realtime/Batch 경로와 구현 ADR 근거
