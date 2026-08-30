# 도메인 Event Simulator 계획

## 목표

Restaurant 도메인에서 재현 가능한 synthetic data를 생성하고, 동일한 Domain
Demand Model로 Historical simulation과 Backend API 기반 Realtime Producer를 지원한다.
Historical 결과는 운영 Backend의 bootstrap 기반이 되며, Backend는 신뢰할 수
있는 EventPublisher 경계까지 제공한다. 이후 데이터 플랫폼 및 Forecast
capability를 설계할 수 있는 기반을 확보한다.

## 현재 아키텍처

### Generator 구성

```text
Deterministic Seed Generator
        ↓
Historical Simulator
        ├── Event History
        └── Final Operational Snapshot
```

`Realtime Producer`는 Backend API를 호출하는 가상 customer client다. 운영
상태와 Realtime Event는 Backend transaction과 outbox가 소유한다.

### 운영 Backend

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
        ↓
[Data Platform TBD]
```

Master Data는 재현 가능한 Seed JSON에서 읽기 전용으로 읽는다. Historical
Event History 전체를 Backend OLTP에 재적용하지 않는다.

## 현재 보장 사항

- 재현 가능한 Historical generation 및 seed 재현성
- Store lifecycle을 반영한 simulation과 Final Operational Snapshot
- Snapshot 기반 PostgreSQL bootstrap 및 재적용 방지
- PostgreSQL 운영 데이터의 Source of Truth와 row lock 기반 inventory 정합성
- `Idempotency-Key` 기반 Order 재시도 보호
- append-only inventory movement ledger와 current inventory projection 분리
- Business state / movement / outbox의 Transactional Outbox 원자적 commit
- lease / retry 기반 Outbox Worker와 at-least-once delivery
- downstream `event_id` deduplication 경계
- Docker Compose 기반 restart persistence 검증

## 현재 확정 경계

```text
Client
→ FastAPI Backend
→ PostgreSQL
→ Transactional Outbox
→ Outbox Worker
→ EventPublisher
→ [Data Platform TBD]
```

**EventPublisher 이후의 데이터 플랫폼 아키텍처는 아직 확정되지 않았다.**

## 다음 단계 — 데이터 플랫폼 아키텍처 설계

현재 명시적으로 확정된 다음 단계는 데이터 플랫폼 아키텍처 설계뿐이다.
이후의 구현 단계와 기술 선택은 아키텍처 설계가 완료된 후 결정한다.

먼저 결정할 항목:

- realtime / batch 요구사항
- 운영 Event ingestion 방식
- Publisher 이후 전송 방식
- Historical / Realtime 통합 방식
- raw/Bronze 계층의 필요 여부와 책임
- canonical analytical model
- Gold/serving model의 필요 여부
- stream processing과 batch processing의 필요 여부
- storage format
- retention / replay
- downstream `event_id` dedup 전략
- forecast / stockout 데이터 요구사항
- cold-start 데이터 요구사항
- local / AWS deployment 경계

## 후보 기능 및 기술

아래는 확정 roadmap이 아닌 후보 또는 보류 항목이다. 아키텍처 설계 또는 제품
요구사항 확인 뒤에만 구현 단계로 승격한다.

- 후보 전송/처리 기술: Kinesis, Firehose, Flink, S3, Iceberg, Glue
- 후보 데이터 계층: Bronze / Silver / Gold, downstream consumers
- 후보 제품 기능: POS Simulator, Cold Start / Similar Store,
  Forecast / Stockout Risk, Purchase Recommendation, AI Agent / Tool Calling
- 보류된 플랫폼 기능: Schema Registry, Authentication / Authorization,
  Kinesis delivery, production deployment, DLQ, backup/restore, multi-region HA

## 완료된 마일스톤

### Generator 기반 — 완료

- Core clock, schedule, traffic model, 재현 가능한 randomness
- Restaurant Master Data, Recipe/BOM, sales/inventory/procurement 흐름
- Historical simulation, streaming 검증, 계절성 및 scenario 지원
- Backend API 기반 Realtime customer traffic producer
- Historical output용 JSON/Avro, writer, Corruption/Data Quality utility
- Event Contract v1 및 local schema validation

### Generator 확장 — 완료

- 2/10/100 Store world를 위한 재현 가능한 Store/Area Seed Generator
- Store lifecycle (`opened_at`, `is_active`) 및 확장 가능한 traffic/menu demand
- byte-stable export/load 검증을 포함한 Final Operational Snapshot v1

### Backend D1–D6 — 완료

- FastAPI 운영 API, file-backed MVP, Read API, Order/Receipt 흐름
- Snapshot bootstrap, persistence/restart/recovery 검증, local integration
- File mode는 single-process reference/local MVP로 유지

### Backend D7 — 완료

- PostgreSQL migration, Alembic, Snapshot bootstrap marker, 운영 상태
- row locking, current inventory projection, append-only movement ledger
- Order `Idempotency-Key` 및 Purchase Order 동시성 보호
- Transactional Outbox 원자적 기록, lease 기반 retry worker, at-least-once 계약
- PostgreSQL Docker Compose E2E, pending Event 및 restart recovery 검증

## 유지할 핵심 설계 결정

- Generator는 synthetic world를 생성하고, Backend는 실제 운영 상태를 소유한다.
- Store traffic과 menu demand는 계속 분리된 책임으로 유지한다.
- Inventory projection, inventory movement ledger, outbox delivery record는 서로
  다른 책임을 가진다.
- `OPENING_BALANCE`는 Backend ledger 초기화 기록이며, 외부 inventory receipt
  Event가 아니다.
- 데이터 플랫폼 기술과 구현 순서는 아키텍처 설계 단계가 끝날 때까지 TBD로
  유지한다.
