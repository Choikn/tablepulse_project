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
                                      ├→ Firehose → S3 Bronze
                                      └→ Flink ───────────────┐
                                                              │
PostgreSQL Inventory                                         │
      ↓ every 5 minutes                                      │
Reconciliation Job → Settlement Kinesis ─────────────────────┤
                                                              ↓
                                               DynamoDB Realtime State
                                                              │
S3 Bronze → Silver Facts → Gold Baselines ───────────────────┤
PostgreSQL Current Operational Data ─────────────────────────┤
                                                              ↓
                                                     Decision Service
                                                              ↓
                                         Forecast / Stockout Risk /
                                         Reorder Recommendation
```

핵심 책임은 다음과 같습니다.

```text
PostgreSQL = Operational Current Truth
Bronze     = Event History / Replay Source
Silver     = Canonical Atomic Business Facts
Gold       = Historical Baseline / Historical Analytics
Flink      = Realtime State + Settlement 적용
DynamoDB   = 재생성 가능한 Current Read Model
Decision   = Realtime + Gold + PostgreSQL Current 조합
```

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

특정 Snapshot으로 로컬 Backend를 초기화하려면:

```bash
HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
docker compose up --build -d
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
- shared Restaurant Event Contract
- Historical Bronze uploader
- Docker Compose local E2E

진행 중 또는 다음 구현 대상:

- Kinesis / Firehose Realtime Bronze
- Managed Flink Realtime State
- Settlement Kinesis + 5분 Reconciliation
- Silver / Gold Batch
- Decision Service / Store-HQ read model

TABLEPULSE는 범용 ERP/WMS나 완전 자동 발주 시스템을 목표로 하지 않습니다.