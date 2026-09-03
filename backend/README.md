# Restaurant Operational Backend

이 Backend는 TABLEPULSE의 **Realtime Operational System**이다.

## 책임

```text
FastAPI
→ PostgreSQL Operational Current Truth
→ Transactional Outbox
→ Outbox Worker / Event Publisher
→ Realtime Kinesis
```

Backend는 Silver/Gold/Forecast를 직접 계산하지 않는다.

## PostgreSQL

PostgreSQL mode가 운영 기준이다.

주요 책임:

- current inventory
- inventory movement ledger
- orders
- purchase orders
- idempotency requests
- master data
- outbox events

Historical Snapshot은 one-time bootstrap input이며 bootstrap 이후 runtime Source of Truth가 아니다.

## Order Transaction

```text
Store/Menu/BOM 검증
→ required inventory rows deterministic lock
→ 전체 재고 검증
→ inventory 감소
→ Order 저장
→ SALE_CONSUMPTION movement 저장
→ 필요 시 Purchase Order 저장
→ EventEnvelope outbox 저장
→ COMMIT
```

하나라도 실패하면 partial mutation을 남기지 않는다.

## Receipt Transaction

```text
Purchase Order lock/검증
→ inventory lock
→ inventory 증가
→ RECEIPT movement 저장
→ PO RECEIVED
→ inventory_received outbox 저장
→ COMMIT
```

현재 full receipt만 지원한다.

## Transactional Outbox

Business State, inventory movement, EventEnvelope payload를 같은 DB transaction에서 commit한다.

Outbox Worker:

```text
claim
→ publish
→ success/failure state update
```

Delivery는 at-least-once다. 동일 `event_id`가 다시 전달될 수 있으므로 downstream은 `event_id`를 dedup identity로 사용한다.

Backend EventEnvelope의 `source`는 `backend`다.

## Event Order / Sequence

Order transaction에서 생성 가능한 Event:

```text
order_created
→ inventory_consumed (ingredient별)
→ purchase_order_created (필요 시)
```

Receipt:

```text
inventory_received
```

Inventory mutation에는 `(store_id, ingredient_id)` scope의 `inventory_sequence`를 사용한다.

Purchase Order lifecycle에는 `purchase_order_sequence`를 사용한다.

## Data Platform 이후 경계

```text
Outbox Worker / Publisher
      ↓
Realtime Kinesis
  ├─→ Firehose → S3 Bronze
  └─→ Flink → DynamoDB Realtime State
```

5분 Data Platform Reconciliation은 Backend/PostgreSQL에서 current inventory를 읽어 Settlement를 만드는 작업이 아니다.

```text
S3 Bronze
+
Flink processing/state metadata
→ 5분 Reconciliation
→ PASS / FAIL
→ FAIL이면 Targeted Bronze recalculation
→ Settlement Kinesis
→ Flink
→ DynamoDB correction
```

Backend/PostgreSQL은 이 경로의 Settlement source가 아니다. PostgreSQL은 계속 Backend의 Operational Current Truth이며, Current Decision에서 필요한 운영정보를 제공할 수 있다.

Backend의 `scripts/verify_postgres_e2e.py`에 있는 PostgreSQL 내부 inventory/movement reconciliation 검사는 Data Platform 5분 Reconciliation과 별도 책임이다.

## Bootstrap

```text
Alembic migration
→ Master Data bootstrap
→ Historical Snapshot one-time import
→ bootstrap marker
```

특정 Historical Snapshot을 사용하려면 repository root에서:

```bash
HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
docker compose up --build -d
```

로컬 DB를 새 Snapshot으로 다시 초기화하려면:

```bash
docker compose down -v
```

## Local Run

```bash
docker compose up --build -d
curl http://localhost:8000/healthz
```

E2E:

```bash
cd backend
uv run python scripts/verify_postgres_e2e.py
```

## 주요 API

| Endpoint | 역할 |
| --- | --- |
| `GET /healthz` | readiness |
| `GET /stores/{store_id}/inventory` | Operational inventory |
| `GET /stores/{store_id}/menu-availability` | 메뉴 판매 가능 여부 |
| `GET /stores/{store_id}/purchase-orders` | PO 조회 |
| `POST /stores/{store_id}/orders` | 주문 처리 |
| `POST /stores/{store_id}/purchase-orders/{purchase_order_id}/receive` | PO 입고 |

## 관련 문서

- [Root README](../README.md)
- [Event / Bronze](../docs/data-processing/01-event-bronze.md)
- [Realtime / Reconciliation](../docs/data-processing/04-realtime-processing.md)
- [Architecture Evaluation](../docs/data-platform-architecture-evaluation.md)

Backend 코드가 Data Platform의 저장/처리 Contract를 임의로 소유하지 않는다.
