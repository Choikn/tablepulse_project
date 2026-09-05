# TABLEPULSE

> 실시간 재고 분석과 품절 위험 예측을 위한 외식업 데이터 플랫폼

TABLEPULSE는 음식점의 주문·판매·재고·발주 데이터를 연결해 **향후 품절 위험과 발주 의사결정을 지원하는 Human-in-the-loop 시스템**입니다.

## 전체 흐름

```text
Historical Generator
  ├─ events.jsonl ─────────────────────────────→ S3 Bronze
  └─ snapshot.json ────────────────────────────→ PostgreSQL Bootstrap

Realtime Request
      ↓
FastAPI → PostgreSQL → Transactional Outbox → Publisher
                                             ↓
                                     Realtime Kinesis
                                      ├→ Firehose → S3 Bronze ───────┐
                                      └→ Flink → DynamoDB ───────────┤
                                                                     │
                                                           every 5 minutes
                                                                     ↓
                                                              Reconciliation
                                                           PASS     │     FAIL
                                                                    │       ↓
                                                                    │ Targeted Bronze Batch
                                                                    │       ↓
                                                                    └→ Settlement Kinesis
                                                                            ↓
                                                                          Flink
                                                                            ↓
                                                             DynamoDB correction

S3 Bronze → Silver Facts ─┐
PostgreSQL Master → S3 Reference ─┤
                                 ↓
                            Gold Baselines
                                 │
DynamoDB Realtime State ──────────┤
PostgreSQL Current Data ──────────┤
                                 ↓
                         Decision Service
                                 ↓
               Forecast / Stockout Risk /
               Reorder Recommendation
```

핵심 책임은 다음과 같습니다.

```text
PostgreSQL = Backend Operational Current Truth / Current Decision Data
Bronze     = Event History / Replay / Reconciliation Source
Silver     = Canonical Atomic Business Facts
Reference  = Historical Gold 계산용 Master Snapshot
Gold       = Historical Baseline / Historical Analytics
Flink      = Realtime State + Correctness State + Settlement 적용
DynamoDB   = 재생성 가능한 Current Read Model
Decision   = Realtime + Gold + PostgreSQL Current 조합
```

5분 Reconciliation은 PostgreSQL inventory를 읽어 정기 Settlement를 만드는 작업이 아닙니다. S3 Bronze와 Flink processing/state metadata를 같은 closed window / sequence 기준으로 검사하고, mismatch가 확인된 경우에만 Bronze 기반 Targeted Settlement를 생성합니다.

## Event Contract

현재 Restaurant Event는 다음 네 가지입니다.

```text
order_created
inventory_consumed
purchase_order_created
inventory_received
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

`source`는 `historical-generator` 또는 `backend`이며, `ingested_at`은 EventEnvelope field가 아니라 Bronze ingestion metadata입니다.

## Technical Documentation

데이터 처리 상세 Source of Truth는 다음 5개 문서입니다.

| 영역 | 문서 |
| --- | --- |
| Event / Bronze | [`docs/data-processing/01-event-bronze.md`](docs/data-processing/01-event-bronze.md) |
| Bronze → Silver | [`docs/data-processing/02-bronze-to-silver.md`](docs/data-processing/02-bronze-to-silver.md) |
| Reference / Gold | [`docs/data-processing/03-reference-and-gold.md`](docs/data-processing/03-reference-and-gold.md) |
| Realtime / Reconciliation | [`docs/data-processing/04-realtime-processing.md`](docs/data-processing/04-realtime-processing.md) |
| Decision Serving | [`docs/data-processing/05-decision-serving.md`](docs/data-processing/05-decision-serving.md) |

보조 문서:

| 질문 | 문서 |
| --- | --- |
| 왜 이 AWS/Data Platform 구조를 선택했는가? | [`docs/data-platform-architecture-evaluation.md`](docs/data-platform-architecture-evaluation.md) |
| S3 prefix / partition / DynamoDB key는? | [`docs/data-platform-storage-layout.md`](docs/data-platform-storage-layout.md) |
| freshness / replay / query 요구사항은? | [`docs/data-platform-workload-requirements.md`](docs/data-platform-workload-requirements.md) |
| Historical Batch smoke 실행은? | [`docs/historical-batch-smoke-runbook.md`](docs/historical-batch-smoke-runbook.md) |

## Historical + Realtime

Historical run은 두 artifact를 만듭니다.

```text
events.jsonl
→ Historical Bronze → Silver → Gold

snapshot.json
→ PostgreSQL one-time bootstrap
```

Historical Event 전체를 PostgreSQL에 replay해서 현재 상태를 만들지 않습니다.

Historical Gold는 운영 PostgreSQL을 매번 직접 JOIN하지 않습니다.

```text
PostgreSQL Master
→ S3 Reference Snapshot
+ Silver Facts
→ Gold Baseline
```

현재 시점의 Decision은 별도로 PostgreSQL Current Data를 사용할 수 있습니다.

```text
DynamoDB Realtime State
+ Gold Baseline
+ PostgreSQL Current Data
→ Decision Service
```

새 로컬 PostgreSQL volume을 초기화할 때만 완료된 Historical run의 Snapshot 경로가 필요하다.
bootstrap은 일반 서비스 기동과 분리되어 있으므로, 이미 초기화된 DB에서는 Snapshot 없이
Backend, Outbox Worker, Realtime Producer를 시작할 수 있다.

```bash
HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
docker compose \
  -f docker-compose.yml \
  -f docker-compose.bootstrap.yml \
  run --build --rm bootstrap

docker compose up --build -d
```

기본 local 경로에서 Outbox Worker는 Kinesis가 아니라 `backend-events` volume의
`events.jsonl`에 Event를 기록한다.

이미 실행 중인 Backend/Outbox Worker를 유지한 채 Realtime Producer만 시작하거나
재빌드할 때는 반드시 `--no-deps`를 사용한다. 그렇지 않으면 기본 Compose 설정이
Outbox Worker를 다시 만들면서 publisher가 `file`로 되돌아갈 수 있다.

```bash
docker compose --profile realtime-producer \
  up --no-deps --build -d realtime-producer
```

Producer와 local Outbox 결과는 다음처럼 확인할 수 있다.

```bash
docker compose logs --tail=100 realtime-producer
docker compose exec outbox-worker tail -n 20 /runtime/events/events.jsonl
```

### Local Kinesis Publisher

AWS Kinesis → Firehose → S3 Bronze를 검증할 때는 `docker-compose.kinesis.yml`
override가 Outbox Worker의 `EVENT_PUBLISHER=kinesis`와 AWS credential mount를 제공한다.
기본 `docker compose up`만 실행하면 Worker가 `file` publisher로 돌아갈 수 있으므로,
Kinesis Worker를 생성하거나 전체 서비스를 다시 올리는 모든 명령에는 이 override를
함께 사용한다.

```bash
KINESIS_STREAM_NAME=tablepulse-restaurant-events \
AWS_REGION=ca-central-1 \
AWS_CONFIG_DIR=/home/amoneynous/.aws \
docker compose \
  -f docker-compose.yml \
  -f docker-compose.kinesis.yml \
  --profile realtime-producer \
  up --build -d
```

Kinesis Worker만 복구하거나 재생성할 때는 다음 명령을 사용한다.

```bash
KINESIS_STREAM_NAME=tablepulse-restaurant-events \
AWS_REGION=ca-central-1 \
AWS_CONFIG_DIR=/home/amoneynous/.aws \
docker compose \
  -f docker-compose.yml \
  -f docker-compose.kinesis.yml \
  up -d --force-recreate outbox-worker
```

현재 publisher는 다음으로 확인한다.

```bash
docker compose exec outbox-worker sh -lc \
  'printf "EVENT_PUBLISHER=%s\\nKINESIS_STREAM_NAME=%s\\n" "$EVENT_PUBLISHER" "$KINESIS_STREAM_NAME"'
```

Realtime Producer는 Backend Master reference를 startup 시 읽어 traffic 및 menu demand를
만들고, 주문 시점에는 Backend availability/order API를 호출한다. Producer image에는
Generator seed를 포함하지 않는다.

```text
PostgreSQL Master
→ Backend read-only reference
→ Realtime Producer startup cache

Realtime Producer
→ Backend menu availability
→ Backend order API
```

기존 로컬 PostgreSQL volume을 초기화해야 하면:

```bash
docker compose down -v
```

## Project Management

```text
Linear = WHY / WHAT / WHEN
GitHub = HOW / Technical Source of Truth
```

기술 계약 변경은 관련 코드와 Git 문서를 같은 PR에서 갱신합니다.

## 현재 구현 범위

구현됨:

- Historical Simulator / Snapshot
- FastAPI Operational Backend
- PostgreSQL / Transactional Outbox
- Outbox Worker → Kinesis → Firehose → S3 Bronze (선택적 AWS Compose E2E)
- shared Restaurant Event Contract
- Historical Bronze uploader
- Docker Compose local E2E

로컬 Compose는 기본적으로 Outbox Event를 Docker volume의 JSONL로 publish한다.
AWS Kinesis → Firehose → S3 Bronze 검증은 위 `Local Kinesis Publisher` 절차를
사용한다. AWS credential은 repository에 저장하지 않는다.

진행 중 또는 다음 구현 대상:

- Managed Flink Realtime State
- Bronze ↔ Flink 5분 Reconciliation + Targeted Settlement
- Silver / Gold Batch + Reference Snapshot
- Decision Service / Store-HQ read model

TABLEPULSE는 범용 ERP/WMS나 완전 자동 발주 시스템을 목표로 하지 않습니다.
