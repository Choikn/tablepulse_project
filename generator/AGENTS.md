# AGENTS.md

## 1. 문서 목적과 Source of Truth

이 문서는 Codex/AI Agent가 모든 작업에서 지켜야 하는 **현재의 아키텍처
불변 규칙과 엔지니어링 규칙**이다. 구현 진행 상태와 단계별 roadmap은 여기서
관리하지 않는다.

```text
AGENTS.md   = 지속적으로 지켜야 하는 아키텍처 / 엔지니어링 불변 규칙
PLAN.md     = 현재 상태, 다음 단계, 구현 로드맵
Current Code = 실제 구현 상태
User Prompt = 이번 작업 범위
```

작업을 시작하기 전에 항상 `AGENTS.md`, `PLAN.md`, 관련 current code를 함께
확인한다. 문서와 코드가 충돌하면 추측으로 대규모 변경하지 않는다. 차이를
확인하고 기존 architecture를 보존하는 최소 변경 방향을 선택하며, 범위가
중요하게 달라지면 사용자에게 설명한다.

User Prompt가 특정 Phase 또는 문서 작업만 요청하면 인접 단계나 기능을
임의로 구현하지 않는다.

프로젝트 문서의 자연어 설명은 기본적으로 한국어로 작성한다. 코드 식별자,
기술명, 프로토콜명, 클래스명, 환경변수명, Event Type 등 원문 유지가 더 명확한
항목은 영어를 유지할 수 있다.

## 2. 현재 아키텍처

### Generator

Generator는 synthetic world를 만드는 애플리케이션이다.

- Deterministic Seed Generator: Master Data와 초기 운영 configuration 생성
- Historical Simulator: streaming Event History와 최종 Operational Snapshot 생성
- Realtime Producer: Backend API를 호출하는 가상 customer traffic client
- Restaurant Scenario / Data Quality Corruption
- Event Contract, Serializer, Writer

Realtime Producer는 inventory, BOM 차감, procurement, receipt, Event 생성을
소유하지 않는다. Backend의 menu availability를 조회하고 Order API만 호출한다.
Historical Simulator는 분석용 Event History와 final Snapshot을 생성하기 위한
독립된 simulation state를 소유한다.

### Backend

Backend는 실제 realtime restaurant 운영 애플리케이션이다.

- FastAPI operational API
- PostgreSQL 운영 데이터의 Source of Truth
- 현재 `inventory` projection
- append-only `inventory_movements` ledger
- Orders / Purchase Orders / inventory policy state
- Order `Idempotency-Key`
- Transactional Outbox / Outbox Worker
- `EventPublisher` boundary

현재 확정된 운영 경계는 다음까지다.

```text
Client
→ FastAPI Backend
→ PostgreSQL
→ Transactional Outbox
→ Outbox Worker
→ EventPublisher
→ [Data Platform TBD]
```

EventPublisher 이후 전송, 처리, 저장소, consumer 아키텍처는 아직 확정되지
않았다. 데이터 플랫폼 구현 로드맵은 PLAN의 아키텍처 설계 이후에만
결정한다.

Generator의 serializer/writer/corruption utility는 Historical output과 contract
검증용이며 Realtime Producer delivery 경로가 아니다. Kinesis, Kafka, Firehose,
Flink, S3 Bronze/Silver/Gold, Iceberg, Glue는 확정된 아키텍처로 가정하지 않는다.

## 3. 책임 분리

### Core, Domain, Application 책임

Core는 domain-independent simulation 관심사를 담당한다.

- Clock, schedule semantics, traffic orchestration, 공통 Event 처리 방식
- serializer/writer 선택과 runtime orchestration

Restaurant Domain은 restaurant business 의미를 담당한다.

- Master Data relationship, Recipe/BOM, traffic/menu profile
- inventory/procurement semantics, scenario policy, domain payload

Application layer는 조립과 I/O 경계를 담당한다.

- Generator runtime 및 Backend API/worker bootstrap
- persistence, serializer, writer, publisher 선택

Core에 restaurant 이름을 검사하는 조건문을 넣지 않는다. Domain code가 전송,
writer, HTTP, database 세부사항을 직접 소유하지 않는다. Route는 business
transaction 또는 SQL query를 직접 조립하지 않는다.

### 과도한 일반화 금지

두 개 이상의 실제 구현이 필요한 경계에서만 abstraction을 만든다.

적절한 교체 경계의 예:

- Clock
- Serializer
- Writer / EventPublisher
- persistence backend
- traffic profile / scenario

명시적 필요 없이 plugin framework, DI container, generic repository,
UnitOfWork framework, rule DSL, workflow engine, generic event bus를 만들지
않는다.

## 4. Simulation 불변 규칙

### 시간

Business logic에서 `datetime.now()`를 직접 호출하지 않는다. Generator는
`SimulationClock` 또는 전달받은 simulation time을 사용한다.

- `RealtimeClock`은 wall-clock 현재 시각을 의미한다.
- scaled realtime은 별도 clock으로 다루며 `RealtimeClock` 의미를 섞지 않는다.
- `HistoricalClock`은 virtual time을 진행하며 sleep으로 과거를 재생하지 않는다.
- Simulation Time과 Generation Pace는 분리한다.

Backend는 operational system이므로 실제 timezone-aware 현재 시간을 사용한다.
테스트 가능한 작은 `now` callable은 허용하지만 Generator clock을 Backend
domain logic으로 import하지 않는다.

### Schedule, traffic, demand

- Schedule은 이벤트 발생 가능 여부를 결정한다.
- Traffic은 발생 강도를 결정한다.
- Store Traffic과 Menu Demand는 별도 책임이다.
- Store-level modifier는 전체 주문 강도에, menu-level modifier는 주문 뒤 메뉴
  선택 weight에만 적용한다.
- seasonality와 scenario는 simulation time을 기준으로 재현 가능하게 판단한다.

### Historical generation

- Historical event는 streaming/chunk 처리한다. 전체 event를 `list()`로
  메모리에 materialize하지 않는다.
- Store lifecycle은 `is_active`와 `opened_at`을 고려한다. 개점 전 Store는
  simulation world에 존재하지 않는다.
- Late-open inventory activation은 runtime state initialization이며 business
  Event가 아니다.
- Historical 결과는 Event History와 final Operational Snapshot으로 구분한다.
- Snapshot은 EventEnvelope가 아닌 current state export이며, completed history와
  Master Data를 중복하지 않는다.

### Seed와 재현성

- Master identity와 관계는 실행마다 Faker/UUID로 새로 만들지 않는다.
- 동일 seed, master data, period, scenario, configuration은 가능한 한 동일한
  output을 생성해야 한다.
- Python `hash()`에 의존하지 않는다.
- 새로운 randomness stream은 deterministic seed derivation을 사용하고 기존
  stream의 소비 순서를 불필요하게 바꾸지 않는다.

## 5. Restaurant domain 불변 규칙

### Master Data와 Event

Master Data와 transaction/event를 분리한다.

- Master Data: Area, Store, Menu, StoreMenu, Ingredient, Recipe/BOM, Supplier,
  lead time, initial operational configuration
- Event/operational data: order, inventory consumption, purchase order, receipt,
  current inventory

Event는 안정적인 Master Data ID를 참조하며 실행 중 새로운 Master entity를
만들지 않는다. Recipe/BOM usage를 generator 또는 Backend business flow에
hardcode하지 않는다.

### Sales와 Procurement

Sales와 Procurement는 서로 다른 business responsibility다.

```text
Sales:       order → BOM-based inventory consumption
Procurement: inventory policy → purchase order → receipt
```

Purchase Order 생성은 Inventory 증가가 아니며, 실제 receipt만 Inventory를
증가시킨다. Sales order 뒤에 receipt를 강제로 연결하지 않는다.

### Scenario와 Corruption

Business Scenario와 Data Quality Corruption을 혼동하지 않는다.

- Scenario는 정상 domain pattern 위에 valid business condition을 만든다.
- Corruption은 valid EventEnvelope 생성과 canonical serialization **후** optional
  fault injection으로 적용한다.
- Domain Generator는 항상 정상 event를 만든다. Simulator는 anomaly를 탐지하거나
  격리하지 않는다.
- Structured corruption과 malformed serialized bytes corruption은 책임을
  분리한다.
- Corruption disabled 상태는 baseline output을 바꾸지 않는다.

## 6. Event contract와 I/O

### Event contract

Common EventEnvelope와 Domain payload를 분리한다.

```text
EventEnvelope metadata
└── data: event-specific domain payload
```

Generator와 Backend는 shared `restaurant-contract` package의 EventEnvelope,
validator, local schema provider, Contract v1 schema를 사용한다. 새로운 Backend
전용 event schema 또는 wire format을 만들지 않는다.

Contract validation, referential quality, business-rule quality는 서로 다르다.
Master Data lookup을 contract validator의 책임으로 넣지 않는다.

### Serialization과 delivery

```text
Valid EventEnvelope → Contract validation → Serializer → payload → Writer/Publisher
```

Serializer는 Writer/Publisher를 모르며, Writer/Publisher는 domain logic 또는
Event payload meaning을 해석하지 않는다. JSON과 Avro의 existing contract wire
semantics를 변경할 때는 explicit versioning rule을 따른다.

## 7. Backend 운영 불변 규칙

### Persistence와 bootstrap

- PostgreSQL mode에서는 PostgreSQL만 operational source of truth다.
- File mode와 PostgreSQL mode 사이에 dual-write 또는 mixed read/write를 만들지
  않는다.
- Historical Snapshot은 one-time bootstrap input이며 runtime source가 아니다.
- bootstrap marker가 존재하면 Snapshot을 재적용하지 않는다.
- Snapshot에 state가 없는 Store는 `NOT_INITIALIZED`이며 initial seed fallback을
  임의로 만들지 않는다.

### Inventory projection과 ledger

- `inventory.quantity`는 availability와 order validation에 사용하는 current
  operational projection이다.
- `inventory_movements`는 append-only audit/reconciliation ledger다.
- hot path에서 movement `SUM`으로 current inventory를 재계산하지 않는다.
- 최소 movement semantics는 `OPENING_BALANCE`, `SALE_CONSUMPTION`, `RECEIPT`다.
- `OPENING_BALANCE`는 snapshot bootstrap ledger initialization이며 receipt event나
  external Event가 아니다.
- `ADJUSTMENT`는 향후 확장 가능한 type일 뿐, 명시적 요구 없이 adjustment flow를
  구현하지 않는다.

### Transaction과 concurrency

- Order/Receipt mutation은 PostgreSQL transaction 안에서 처리한다.
- multi-ingredient Order는 required inventory row를 deterministic ingredient ID
  ordering으로 lock하고, 모두 검증한 뒤에만 mutation한다.
- 한 ingredient 부족 시 partial consumption, Order, movement, PO, outbox record가
  남아서는 안 된다.
- Purchase Order receipt는 PO row/state와 inventory row를 보호하여 중복 receipt를
  막는다.
- Order `Idempotency-Key`는 same Store/key의 successful replay를 재사용하며,
  다른 request fingerprint는 conflict다.

### Outbox와 delivery

- Business state, inventory movement, and outbox Event record는 같은 DB
  transaction으로 commit한다.
- mutation service가 external EventPublisher를 직접 호출하지 않는다.
- Outbox Worker는 stored Contract v1 payload를 재구성 없이 전달한다.
- Outbox delivery guarantee는 **at-least-once**다. exactly-once를 주장하지 않는다.
- worker lease expiry와 publish-success-before-mark crash는 동일 `event_id`의
  redelivery를 허용한다.
- downstream deduplication identity는 `event_id`다. downstream dedup 구현 자체는
  현재 Backend 책임이 아니다.

### Backend 범위 제한

Backend는 범용 WMS/ERP가 아니다. 명시적 요구 없이 다음을 확장하지 않는다.

- inventory adjustment API / stock-count approval
- waste, spoilage, transfer, return, lot, expiry, warehouse workflow
- partial receipt, PO approval workflow
- generic CQRS/event-bus/repository framework
- new database, service, infrastructure, or external cloud resource

Authentication/authorization, Kinesis publisher, production deployment, backup,
DLQ, multi-region HA 역시 User Prompt와 PLAN scope 없이 추가하지 않는다.

## 8. 엔지니어링 규칙

### 최소한의 안전한 변경

- 현재 동작하는 구조를 대규모 refactor하지 않는다.
- user-owned dirty worktree 변경은 보존하며 unrelated change를 되돌리지 않는다.
- destructive command는 명확한 요청과 정확한 대상 확인 없이 실행하지 않는다.
- Master Seed, Snapshot input, Runtime State의 read/write ownership을 섞지 않는다.
- 설명/diagnostic metadata가 Event Contract v1 payload를 변경해서는 안 된다.

### 의존성과 프로젝트 구조

- Python version은 각 `pyproject.toml`의 `requires-python`을 따른다.
- dependency management는 `uv`와 lockfile을 사용한다.
- `requirements.txt`, pip-only dependency management, Poetry, Pipenv를 명시적
  요청 없이 도입하지 않는다.
- Generator와 Backend는 별도 application 역할을 유지한다. application layer를
  서로 import하지 않는다.
- shared Event Contract만 workspace package boundary로 재사용한다.

### 테스트와 검증

- 변경 위험에 비례하는 unit/integration/regression 검증을 수행한다.
- clock, randomness, external writer, database boundary는 테스트 가능하게 만든다.
- 실제 AWS/resource 호출은 명시적 integration scope 없이 수행하지 않는다.
- 코드 변경 시 관련 pytest와 `ruff check`를 실행한다. User Prompt가 명시한
  command가 있으면 반드시 실행한다.
- 문서 전용 변경에서는 code/test 실행을 새로 요구하지 않으며, formatting/link
  consistency만 확인한다.

## 9. 작업 절차

1. AGENTS.md, PLAN.md, 관련 code를 읽고 current state를 확인한다.
2. User Prompt의 scope와 non-goals를 명확히 한다.
3. current invariant를 보존하는 최소 변경을 설계·구현한다.
4. changed behavior와 persistence/event boundary 영향을 검증한다.
5. 변경 파일, 검증 결과, 남은 boundary를 간결하게 보고한다.

존재하지 않는 file/function/feature를 가정하지 않는다. 명시적 요청 없이
인접 Phase, candidate technology, infrastructure, new domain을 함께 구현하지
않는다.
