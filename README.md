# TABLEPULSE

> 실시간 재고 분석과 품절 위험 예측을 위한 외식업 데이터 플랫폼

TABLEPULSE는 음식점의 주문·판매·재고·발주 데이터를 연결해 **향후 품절 위험과 발주 의사결정을 지원하는 데이터 기반 재고 운영 시스템**입니다.

현재 재고만 보는 것이 아니라 과거 판매/소비 패턴, 최근 소비 속도, Recipe(BOM), 공급 Lead Time과 미입고 발주량을 함께 사용해 예상 소진 시점과 발주 필요성을 계산합니다. 최종 발주는 자동 실행하지 않고 Store Manager가 승인·수정·거절하는 Human-in-the-loop 구조를 지향합니다.

## 핵심 사용자

- **Store Manager — MVP Primary**: 현재 재고, 최근 판매/소비, 예상 소진, Stockout Risk, 발주 권장
- **HQ Manager — Contract Now / UI Later**: 매장·지역별 판매/소비/위험 비교
- **Data Engineer / Platform Operator**: ingestion, DQ, sequence, reconciliation, settlement, replay 상태

## 시스템 책임

```text
Historical Generator ───────────────→ S3 Bronze
       │                                  │
       └→ Final Snapshot → PostgreSQL     │
                                          ▼
Realtime Request → FastAPI → PostgreSQL → Outbox → Kinesis
                                                   ├→ Firehose → S3 Bronze
                                                   └→ Flink → DynamoDB Realtime Primitive

S3 Bronze → Periodic Batch → Silver Iceberg → Gold Baseline

DynamoDB Realtime Primitive
+ Gold Baseline
+ PostgreSQL Operational Reference
        ↓
Serving / Decision Layer
        ↓
Forecast → Expected Depletion → Stockout Risk → Reorder Recommendation
```

핵심 책임 경계:

```text
PostgreSQL       = Operational Current Truth
Bronze           = Immutable Raw Event History / Official Replay Source
Silver           = Canonical Atomic Business Fact History
Gold             = Historical Baseline + HQ Analytical Data
Realtime Serving = 최신 Realtime Primitive
Decision Layer   = Realtime + Gold + Operational Reference를 결합한 현재 의사결정
```

## Event Contract

현재 주요 Event:

```text
order_created
inventory_consumed
purchase_order_created
inventory_received
```

Canonical EventEnvelope v1의 required field:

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

`source`는 최초 logical producer이며 현재 canonical 값은 `historical-generator`, `backend`입니다. `ingested_at`은 platform ingestion metadata이며 Canonical EventEnvelope required field가 아닙니다.

## Historical + Realtime

Historical run은 두 종류의 artifact를 만듭니다.

```text
events.jsonl
→ S3 Bronze → Silver → Gold

snapshot.json
→ PostgreSQL Operational Bootstrap
```

Historical Event 전체를 PostgreSQL에 replay하지 않습니다.

로컬 Backend를 특정 Historical Snapshot으로 bootstrap하려면:

```bash
HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
docker compose up --build -d
```

이미 다른 Snapshot으로 PostgreSQL volume을 초기화했다면 로컬 데이터를 제거한 뒤 다시 실행합니다.

```bash
docker compose down -v

HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
docker compose up --build -d
```

## Technical Documentation — GitHub is HOW

**개발 중 기술적으로 궁금한 내용은 GitHub `docs/`를 Source of Truth로 봅니다.**

| 질문 | Source of Truth |
| --- | --- |
| 전체 물리 Architecture와 선택 근거는? | [`docs/data-platform-architecture-evaluation.md`](docs/data-platform-architecture-evaluation.md) |
| Bronze/Silver/Gold/Realtime의 책임과 Event→Fact 의미는? | [`docs/data-platform-logical-model.md`](docs/data-platform-logical-model.md) |
| 정확한 Dataset grain/column/type/validation은? | [`docs/data-platform-canonical-schemas.md`](docs/data-platform-canonical-schemas.md) |
| S3 어디에 저장하고 어떻게 partition/key를 잡는가? | [`docs/data-platform-storage-layout.md`](docs/data-platform-storage-layout.md) |
| freshness/replay/query/update 요구사항은? | [`docs/data-platform-workload-requirements.md`](docs/data-platform-workload-requirements.md) |
| Forecast/Cold Start/Risk/Recommendation은 어떻게 계산하는가? | [`docs/data-product-serving-contract.md`](docs/data-product-serving-contract.md) |
| Historical Batch를 처음 어떻게 검증하는가? | [`docs/historical-batch-smoke-runbook.md`](docs/historical-batch-smoke-runbook.md) |

기술 계약이 변경되면 관련 코드와 Git 문서를 같은 PR에서 갱신합니다.

## Project Management — Linear is WHAT / WHEN / WHY

Linear는 다음을 관리합니다.

- Product 목적과 사용자 요구사항
- Engineering Roadmap / Milestone
- Issue / dependency / acceptance criteria
- UI/UX 및 비용 같은 project reference
- 팀 실행 상태

Linear Issue에는 상세 기술 계약을 반복해서 복사하지 않고 가능한 경우 위 Git technical document를 참조합니다.

GitHub Issue는 코드/PR 추적을 위한 mirror 역할로 사용하며, 상세 기술 계약의 별도 Source of Truth로 만들지 않습니다.

작업 흐름은 다음을 기본으로 합니다.

```text
Linear Issue 선택
        ↓
Git Technical Contract 확인
        ↓
GitHub Issue / Branch
        ↓
Code + Test
        ↓
Pull Request
        ↓
Linear Done
```

## 현재 구현 상태

### 구현됨

- Historical Simulator / Historical Event materialization
- Final Operational Snapshot
- FastAPI Operational Backend
- PostgreSQL bootstrap
- Order / Inventory / Purchase Order transaction
- Transactional Outbox / Outbox Worker
- shared Restaurant Event Contract
- Docker Compose Local E2E

### 구현 진행

- Historical Bronze upload / Batch smoke path
- Kinesis / Firehose ingestion
- Managed Flink Realtime Primitive
- Periodic Silver/Gold Batch
- Reconciliation / Settlement
- Hybrid Decision Service

Architecture와 Data/Serving Contract는 Git technical docs를 기준으로 구현합니다.

## 프로젝트 범위

TABLEPULSE는 범용 ERP/WMS가 아닙니다.

```text
Restaurant Operational Data
        ↓
Data Platform
        ↓
Demand / Inventory Analysis
        ↓
Stockout Intelligence
        ↓
Human Decision Support
```

재고 실사, 폐기·유통기한 관리, 매장 간 재고 이동, 공급업체 정산, 완전 자동 발주 등은 현재 핵심 MVP 범위가 아닙니다.
