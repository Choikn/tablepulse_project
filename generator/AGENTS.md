# AGENTS.md

## 1. 목적

이 문서는 Generator/Backend/Data Platform 작업에서 AI Coding Agent가 지켜야 하는 핵심 불변 규칙을 정의한다.

```text
AGENTS.md = 지속적인 아키텍처/엔지니어링 규칙
PLAN.md   = Generator 현재 역할과 다음 작업
Current Code = 실제 구현 상태
User Prompt = 이번 작업 범위
```

문서와 코드가 충돌하면 둘 중 하나를 추측해서 맞다고 가정하지 말고 **현재 구현과 Target Contract를 구분**한다.

## 2. Source of Truth

Data Processing:

```text
../docs/data-processing/01-event-bronze.md
../docs/data-processing/02-bronze-to-silver.md
../docs/data-processing/03-reference-and-gold.md
../docs/data-processing/04-realtime-processing.md
../docs/data-processing/05-decision-serving.md
```

Storage:

```text
../docs/data-platform-storage-layout.md
```

Event Contract:

```text
../contracts/restaurant-contract
```

존재하지 않는 field, table, event, AWS resource를 문서만 보고 임의로 구현하지 않는다.

## 3. 현재 책임 경계

```text
Generator = synthetic Historical world + Realtime customer traffic
Backend / PostgreSQL = Operational Current Truth
Transactional Outbox = DB transaction과 Event publish 경계
Bronze = Event History / Reconciliation / Replay Source
Silver = Canonical Atomic Business Facts
Reference Snapshot = Historical Gold용 Master Data
Gold = Historical Baseline / Analytics
Flink = Realtime State + Correctness State + Settlement 적용
DynamoDB = 재생성 가능한 Realtime Read Model
Decision Service = Forecast / Risk / Recommendation
```

## 4. Generator 규칙

- Historical simulation은 virtual time을 사용한다.
- Business logic에서 무분별하게 `datetime.now()`를 호출하지 않는다.
- Historical Event는 streaming/chunk 처리하고 전체 history를 `list()`로 모으지 않는다.
- `events.jsonl`과 `snapshot.json`의 역할을 분리한다.
- Snapshot은 EventEnvelope가 아니다.
- Realtime Producer는 Backend API를 호출하는 client이며 inventory/procurement state를 소유하지 않는다.
- Seed/master identity는 deterministic해야 한다.
- Python `hash()`에 재현성을 의존하지 않는다.
- Scenario와 Corruption은 별도 책임이다.

## 5. Backend 규칙

- PostgreSQL mode에서는 PostgreSQL만 Operational Source of Truth다.
- Historical Snapshot은 one-time bootstrap input이다.
- Order/Receipt mutation은 transaction 안에서 처리한다.
- multi-ingredient Order는 deterministic ordering으로 inventory row를 lock한다.
- Business State + movement + outbox는 같은 transaction으로 commit한다.
- mutation service가 외부 publisher를 직접 호출하지 않는다.
- Outbox delivery는 at-least-once이며 exactly-once를 주장하지 않는다.
- downstream dedup identity는 `event_id`다.
- PostgreSQL Operational Truth라는 이유만으로 Data Platform 5분 Reconciliation source로 사용하지 않는다.

## 6. Event Contract 규칙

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

Current Event Type:

```text
order_created
inventory_consumed
purchase_order_created
inventory_received
```

`source`는 `historical-generator` 또는 `backend`다.

`ingested_at`은 EventEnvelope field가 아니라 Data Platform ingestion metadata다.

Decimal quantity를 binary float로 바꾸지 않는다.

## 7. Ordering 규칙

```text
event_id = duplicate identity
store_id + ingredient_id = Inventory stream
inventory_sequence = Inventory mutation order
purchase_order_id = PO stream
purchase_order_sequence = PO lifecycle order
```

Transport arrival order를 Business Order로 가정하지 않는다.

## 8. Bronze / Silver 규칙

Bronze는 EventEnvelope + `ingested_at`을 보존한다.

기본 설계에 없는 다음 wrapper를 임의로 만들지 않는다.

```text
bronze_event_id
raw_event
raw_payload
```

Silver mapping:

```text
order_created
├─ fact_order
└─ fact_order_item N

inventory_consumed
└─ fact_inventory_movement(CONSUMPTION)

purchase_order_created
└─ fact_purchase_order

inventory_received
├─ fact_receipt
└─ fact_inventory_movement(RECEIPT)
```

Event Contract에 없는 synthetic ID/status/item_count를 필요성 없이 canonical field로 추가하지 않는다.

## 9. Realtime / Reconciliation / Settlement 규칙

Inventory grain:

```text
store_id + ingredient_id
```

Persisted recent consumption field:

```text
recent_consumption_quantity_1h
```

`recent_consumption_rate_1h`를 persisted quantity field 이름으로 사용하지 않는다.

5분 Reconciliation:

```text
S3 Bronze
+
Flink processing/state metadata
→ closed window / processing accounting / sequence continuity 검사
→ PASS / FAIL
```

- PASS는 정상 감사 결과이며 Settlement를 무조건 발생시키지 않는다.
- FAIL이면 영향 key/range만 Targeted Bronze query로 재계산한다.
- PostgreSQL inventory를 5분 Settlement source로 사용하지 않는다.

FAIL correction:

```text
Targeted Bronze recalculation
→ safe settled_sequence
→ correct settled_quantity
→ Settlement Kinesis
→ Flink
→ DynamoDB correction
```

유지할 Settlement state:

```text
settled_sequence
settled_quantity
settlement_version
settled_at
reconciliation_run_id
```

Projection:

```text
current_quantity_projection
= latest settled_quantity
+ valid contiguous live delta after settled_sequence
```

Reconciliation/Batch가 DynamoDB를 직접 수정하지 않는다. Flink를 Realtime Projection writer로 유지한다.

## 10. Gold / Decision 규칙

Gold Historical Batch:

```text
PostgreSQL Master
→ S3 Reference Snapshot

Silver + Reference Snapshot
→ Gold
```

운영 PostgreSQL을 Silver→Gold에서 매번 직접 대량 JOIN하지 않는다.

Cold Start:

```text
STORE → AREA → COHORT → REALTIME_ONLY
```

Current Decision:

```text
Realtime State + Gold + PostgreSQL Current
→ Forecast / Risk / Recommendation
```

PostgreSQL Current는 Supplier/Lead Time/Reorder Policy/Outstanding PO/Current Recipe 등의 현재 운영정보를 제공할 수 있다.

Batch와 Flink에서 동일 최종 Decision Logic을 각각 구현하지 않는다.

Ingredient Risk가 authoritative하며 Menu 영향은 current Recipe로 연결한다.

## 11. 과도한 일반화 금지

명시적 필요 없이 다음을 만들지 않는다.

- generic event bus
- workflow framework
- repository/UoW framework
- plugin framework
- 새로운 DB/cache/search service
- 자동 PO 실행
- 범용 WMS/ERP 기능
- 새로운 Reconciliation/Settlement field 또는 schema

실제 두 개 이상의 구현이 존재하는 경계에서만 abstraction을 만든다.

## 12. 변경/검증 규칙

- user-owned unrelated change를 되돌리지 않는다.
- destructive command는 정확한 대상 확인 없이 실행하지 않는다.
- `uv`와 각 프로젝트 lockfile을 사용한다.
- 코드 변경 시 관련 pytest/ruff를 실행한다.
- 문서 변경 시 링크와 current code/contract의 일치 여부를 확인한다.
- Storage/Partition/Key 변경은 `data-platform-storage-layout.md`도 갱신한다.
- Event Contract 변경은 producer/consumer/test/docs를 함께 확인한다.
- 기존 schema를 바꾸기 전 기존 필드로 해결할 수 없는 correctness 근거를 먼저 제시한다.

## 13. 작업 절차

```text
1. User Prompt 확인
2. 관련 code + Event Contract 확인
3. docs/data-processing 관련 문서 확인
4. 최소 변경 구현
5. 테스트/검증
6. 문서 alignment
7. 남은 mismatch 보고
```
