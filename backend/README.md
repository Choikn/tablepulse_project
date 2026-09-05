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

PostgreSQL mode에서 Backend Runtime의 Stable Master Data source는 PostgreSQL이다.
Generator seed는 Master bootstrap input으로만 사용하며, Backend Runtime이 seed directory를
직접 읽어 운영 판단을 하지 않는다.

Realtime Producer의 배포 runtime도 PostgreSQL에 직접 연결하지 않는다. Producer는
Backend가 제공하는 read-only Master Data reference를 startup 시 읽고, 주문 시에는
menu availability API를 다시 조회한다.

PostgreSQL bootstrap에는 완료된 Historical run의 Snapshot 경로가 필요하다. 다만 bootstrap은
일반 서비스 기동과 분리되어 있으므로, 이미 초기화된 DB를 다시 사용하는 경우에는 지정하지
않아도 된다. 새 volume을 초기화할 때만 repository root에서 다음 명령을 실행한다.

```bash
HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
docker compose \
  -f docker-compose.yml \
  -f docker-compose.bootstrap.yml \
  run --build --rm bootstrap
```

로컬 DB를 새 Snapshot으로 다시 초기화하려면:

```bash
docker compose down -v
```

## Local Run

새 PostgreSQL volume은 먼저 Bootstrap 절차를 한 번 완료해야 한다. 이미 bootstrap된
volume을 사용하는 일반 기동에는 `HISTORICAL_SNAPSHOT_PATH`가 필요하지 않다.

```bash
docker compose up --build -d
curl http://localhost:8000/healthz
```

E2E:

```bash
cd backend
uv run python scripts/verify_postgres_e2e.py
```

### Kinesis Publisher local verification

기본 Compose의 Outbox Worker는 안전한 로컬 검증을 위해 `file` publisher를
사용한다. AWS Kinesis → Firehose → S3 Bronze 경로를 확인할 때만 선택적
Compose override를 사용한다. 기본 Compose를 다시 실행하면 Worker가 `file` publisher로
재생성될 수 있으므로, Kinesis publisher를 유지해야 하는 전체 기동에는 항상 override를
함께 사용한다.

```bash
KINESIS_STREAM_NAME=tablepulse-restaurant-events \
AWS_REGION=ca-central-1 \
AWS_CONFIG_DIR="$HOME/.aws" \
docker compose \
  -f docker-compose.yml \
  -f docker-compose.kinesis.yml \
  up --build -d --force-recreate outbox-worker
```

Kinesis Worker를 유지한 상태에서 Realtime Producer만 시작하거나 재빌드하려면 Worker
의존성을 기동하지 않는다.

```bash
docker compose --profile realtime-producer \
  up --no-deps --build -d realtime-producer
```

현재 Worker publisher는 다음 명령으로 확인할 수 있다.

```bash
docker compose exec outbox-worker sh -lc \
  'printf "EVENT_PUBLISHER=%s\\nKINESIS_STREAM_NAME=%s\\n" "$EVENT_PUBLISHER" "$KINESIS_STREAM_NAME"'
```

`AWS_CONFIG_DIR`은 host의 AWS profile/config directory이며 credential 자체를
repository나 Compose file에 저장하지 않는다. Worker는 boto3 default credential
chain을 사용한다.

```text
Outbox canonical payload
→ Outbox Worker
→ KinesisEventPublisher
→ Kinesis record (Canonical Event + ingested_at)
→ Firehose → S3 Bronze
```

`ingested_at`은 Outbox JSONB에 저장하지 않는다. Worker가 Kinesis record를
생성하는 시점에 UTC로 추가하고, `event_id` 및 `source=backend`는 그대로
보존한다.

## 주요 API

| Endpoint | 역할 |
| --- | --- |
| `GET /healthz` | readiness |
| `GET /realtime/master-data` | Realtime Producer용 Stable Master Data reference |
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
