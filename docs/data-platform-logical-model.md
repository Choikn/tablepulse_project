# TABLEPULSE Data Platform 논리 모델

## 1. 목적과 책임 경계

이 모델은 Store Manager가 최근 메뉴 판매, 재료 소비, 분석용 재고 관측,
Stockout Risk, 발주 Recommendation을 판단하도록 Event History를 분석 데이터로
변환하는 기준이다. Recommendation은 자동 Purchase Order가 아니라 manager의
approve, modify, reject를 위한 입력이다.

각 Silver/Gold Dataset의 실제 Column, Type, Null 및 validation rule은
[`data-platform-canonical-schemas.md`](data-platform-canonical-schemas.md)에서 관리한다.
이 문서는 Dataset의 책임과 처리 의미를 설명한다.

```text
PostgreSQL = 현재 실제 운영 상태의 Source of Truth
Bronze     = 실제 수신한 Event History + 공식 Analytical Replay Source
Silver     = Canonical Atomic Business History
Gold       = Store Manager용 집계·파생·예측 결과
Operations = Pipeline Health + Data Quality
```

PostgreSQL의 현재 재고가 운영 판단 기준이다. Silver의 `remaining_quantity`와 Gold의
`observed_quantity`는 Event에서 얻은 historical/analytical observation이므로 PostgreSQL을
대체하지 않는다. 모든 비즈니스 집계의 기준 시각은 `occurred_at`이다.

## 2. 입력 Contract와 공통 처리 원칙

현재 입력은 `restaurant-contract`의 EventEnvelope v1
(`domain="restaurant"`, `schema_version="1.0"`)이다.

| Envelope field | 의미 | Platform 처리 |
| --- | --- | --- |
| `event_id` | 하나의 business Event identity | Silver event-level Dedup key |
| `event_type` | Event 종류 | transformer 및 Canonical Fact 선택 |
| `schema_version` | Contract version | Bronze 원본 보존 및 transformer 지원 여부 판단 |
| `occurred_at` | timezone-aware business event time | event-time window와 Fact 시간 |
| `run_id` | producer run lineage | Historical/Realtime run 추적 |
| `data` | Event별 business payload | Canonical Fact field 변환 |

`source=HISTORICAL|REALTIME`은 Envelope field가 아니다. Platform ingestion route가
부여하는 metadata이며 `run_id` 문자열을 해석해서 추론하지 않는다. Historical과
Realtime은 같은 EventEnvelope와 같은 Canonical 모델을 사용하며, `source`와 `run_id`는
lineage/debugging 목적일 뿐 business model을 나누지 않는다.

Backend Outbox는 at-least-once, potentially out-of-order다. 따라서 delivery order,
Outbox claim order, broker partition order를 business order로 가정하지 않는다.

## 3. Bronze — 수신 사실과 Replay 기준점

Bronze의 Grain은 **수신 arrival 1건**이다. 동일 `event_id`가 여러 번 도착해도 각각의
arrival을 남긴다. out-of-order Event도 arrival 순서대로 보존한다. Bronze에서 Dedup,
Sequence reorder, BOM join, business aggregation, current inventory 계산을 하지 않는다.

| Dataset | Grain | 핵심 Column | 처리 규칙 |
| --- | --- | --- | --- |
| `bronze_event` | 수신 가능한 Event arrival 1건 | `bronze_event_id`, `event_id`, `event_type`, `schema_version`, `domain`, `occurred_at`, `ingested_at`, `source`, `run_id`, `raw_event`, nullable `raw_payload` | 원본 wire document를 손실 없이 보존한다. 추출 Column은 조회 편의용이며 원본을 대체하지 않는다. |
| `bronze_event_reject` | 처리 불가능한 arrival 1건 | `reject_id`, `raw_payload`, `ingested_at`, `source`, nullable Event 식별자, `error_type`, `error_reason`, `replay_status`, `replayed_at` | parse 오류, unknown type/version, Contract validation 오류, invalid value를 버리지 않고 수정 후 Replay 가능하게 보존한다. |

미래 `schema_version`은 Raw로 보존할 수 있지만, 지원하지 않는 version/type은
Canonical 변환하지 않는다. 이 정책은 schema coexistence를 지원하면서 v1을 느슨하게
해석하지 않기 위한 것이다.

Bronze는 Silver와 Gold의 **공식 Analytical Replay Source**다. Normal processing을
다시 호출하거나 Backend Outbox를 재publish해서 복구하지 않는다.

## 4. Silver — Canonical Fact와 정규화 규칙

Silver는 JSON cleanup 계층이 아니라 Event를 분석 가능한 원자 단위 Canonical Business
Fact로 바꾸는 계층이다. Fact의 Grain, deterministic row key, Event 변환은 다음과 같다.

| Source Event | Canonical Fact / Grain | 핵심 필드와 key | 변환 규칙 |
| --- | --- | --- | --- |
| `order_created` | `fact_order` / Order 1건 | `order_id`, `store_id`, `total_amount`, `item_count`, `occurred_at`, `event_id`; row key=`event_id` | Order 1행을 만든다. |
| `order_created` | `fact_order_item` / Order Item 1건 | `order_item_key=event_id:menu_id`, `order_id`, `store_id`, `menu_id`, `quantity`, `unit_price`, `line_amount` | `items[]`를 explode한다. v1은 같은 Order의 `menu_id` 중복을 허용하지 않는다. |
| `inventory_consumed` | `fact_inventory_movement` / store-ingredient mutation 1건 | `movement_key=event_id`, store, ingredient, order, `inventory_sequence`, `remaining_quantity`, time | `movement_type=CONSUMPTION`, `quantity_delta=-consumed_quantity`로 정규화한다. |
| `purchase_order_created` | `fact_purchase_order` / PO 1건 | `purchase_order_id`, store/supplier/ingredient, `ordered_quantity`, `unit`, `expected_at`, `purchase_order_sequence`, `status`, `event_id` | 생성 Event는 `status=ORDERED`로 표현한다. |
| `inventory_received` | `fact_receipt` / Receipt 1건 | `receipt_key=event_id`, PO/store/supplier/ingredient, received quantity, 두 Sequence | Receipt Fact를 만든다. |
| `inventory_received` | `fact_inventory_movement` / store-ingredient mutation 1건 | `movement_key=event_id`, `inventory_sequence`, `remaining_quantity`, PO reference | `movement_type=RECEIPT`, `quantity_delta=+received_quantity`로 함께 기록한다. |

모든 Fact에는 필요 시 `source`, `run_id`, `schema_version`, `ingested_at`,
`processed_at`을 lineage/운영 metadata로 붙인다. 이 metadata는 Fact의 business key나
Grain을 바꾸지 않는다.

### Dedup과 Sequence

Silver의 event-level Dedup key는 `event_id`다. Dedup은 Canonical Fact를 쓰기 직전 또는
동일 idempotent write 안에서 적용한다. 동일 `event_id`를 Bronze Replay로 다시 읽거나
재전송 받아도 `fact_order` 1행과 그에 해당하는 `fact_order_item` N행만 존재해야 한다.

`inventory_sequence`와 `purchase_order_sequence`는 Dedup key가 아니다.

| Sequence | Business stream | 용도 |
| --- | --- | --- |
| `inventory_sequence` | `(store_id, ingredient_id)` | Inventory Mutation Version 검증 |
| `purchase_order_sequence` | `purchase_order_id` | Purchase Order lifecycle mutation 순서 검증 |

다른 `event_id`가 같은 stream과 같은 Sequence를 주장하면 `sequence_conflict`다. 같은
`event_id`의 재수신은 duplicate다. `42, 44, 43, 42 duplicate`처럼 도착하면 44에서
gap을 기록하고 43에서 gap/out-of-order 상태를 재평가한다. gap이나 late Event만으로
Fact를 삭제하지 않는다. Global ordering은 요구하지 않는다.

### Decimal, Timestamp, Reference Data

v1 wire document의 `consumed_quantity`, `remaining_quantity`, `ordered_quantity`,
`received_quantity`는 Decimal 문자열이다. Silver는 이를 binary floating point가 아닌
`DECIMAL` logical type으로 보존한다. `unit_price`, `total_amount`, Order Item
`quantity`, Sequence는 v1의 양의 정수다. Contract에 currency/금액 scale field가 없으므로
Platform이 임의의 통화나 scale을 부여하지 않는다.

`occurred_at`과 `expected_at`은 timezone-aware ISO-8601 값이다. Raw에는 원본 문자열을
보존하고, Canonical column은 동일 instant를 UTC `TIMESTAMP`로 정규화한다.
`ingested_at`은 Bronze 실제 수신 시각, `processed_at`은 Silver 처리 완료 시각이며 UTC로
기록한다.

Reference Dataset은 `dim_store`, `dim_area`, `dim_menu`, `dim_ingredient`,
`dim_supplier`, `store_menu`, `menu_recipe`, `store_reorder_policy`다. 현재는
current snapshot이며 자동 SCD2가 아니다. transformation/replay run은 사용한 reference
snapshot/version을 기록해야 한다. Historical BOM과 supplier lead-time history는 현재
Data Gap이므로 과거 값을 만들어서 재현하지 않는다.

## 5. Gold — Store Manager MVP

Gold는 Silver의 복사가 아니라 Store Manager 질문에 바로 답하는 집계·파생·예측 결과다.

| Dataset / Grain | 제공 값 | 입력 Lineage | 처리 시점 |
| --- | --- | --- | --- |
| `store_recent_menu_sales` / store-menu-window | 판매 수량, Order 수, 매출, 시간당 판매율, nullable baseline/change | `fact_order_item` | Near-Realtime |
| `store_ingredient_consumption_rate` / store-ingredient-window | 소비 수량, 시간당 소비율 | `fact_inventory_movement`의 CONSUMPTION | Near-Realtime |
| `store_inventory_projection` / store-ingredient-as-of-horizon | observed/expected quantity, nullable depletion time | latest Movement + baseline | Hybrid |
| `store_stockout_risk` / store-ingredient-as-of-horizon | projection, lead time, risk score/level | projection + supplier lead time | Near-Realtime/Hybrid |
| `store_reorder_recommendation` / store-ingredient-as-of | observed quantity, depletion, order time/quantity, risk, reason | risk + reorder policy | Near-Realtime/Hybrid |

실제 재료 소비의 authoritative analytical fact는 `fact_inventory_movement`다.
`fact_order_item × menu_recipe`는 theoretical demand, attribution, reconciliation에
사용할 수 있지만 actual consumption을 대체하지 않는다. Gold는 Silver에서 rebuild
가능해야 한다.

## 6. Replay, Observability, Data Quality

Replay는 Bronze를 직접 읽어 Silver를 전체 또는 기간 단위로 rebuild하고, Silver에서
Gold를 rebuild한다. run metadata에는 대상 기간/Event filter, transformer version,
reference snapshot/version을 남긴다. 동일 Raw 입력과 동일 transformation/reference
input이면 같은 Canonical 결과가 나와야 하며, `event_id` Dedup과 deterministic row key가
이를 보장한다. Replay는 arrival order를 복구하거나 Outbox를 다시 publish하지 않는다.

Business Gold와 Platform Operations는 분리한다. `ops_data_quality_anomaly`의 Grain은
anomaly 1건이며 anomaly ID/type, nullable Event 식별자, stream type/key,
expected/actual Sequence, detected/occurred/ingested time, source/run, detail을 갖는다.

| 항목 | 정의 또는 탐지 의미 |
| --- | --- |
| `ingestion_latency` | `ingested_at - occurred_at`; 발생부터 Bronze 수신까지 |
| `processing_latency` | `processed_at - ingested_at`; Bronze부터 Silver 처리까지 |
| `end_to_end_latency` | `processed_at - occurred_at`; 발생부터 Silver 처리까지 |
| `bronze_freshness` / `silver_freshness` | `now - max(ingested_at)` / `now - max(processed_at)` |
| `gap` | 기대한 다음 Sequence가 아직 도착하지 않음 |
| `out-of-order` | 더 큰 Business Sequence가 먼저 도착 |
| `stale` | 최신 Sequence 반영 뒤 과거 Event 도착 |
| `sequence_conflict` | 다른 `event_id`가 같은 Business Sequence 주장 |

운영은 ingestion/processing count와 rate, latency/freshness, duplicate/reject,
Sequence Quality, Replay success/failure를 관측한다. negative latency, zero ingestion,
freshness breach, reject/duplicate 급증, persistent gap, Replay failure는 조사/alert
후보다.

## 7. 현재 데이터와 다음 작업의 경계

**AVAILABLE NOW:** 4종 Event, Order Item price snapshot, actual inventory consumption,
Event 기반 Inventory Observation, Purchase Order lifecycle, Store/Area/Menu/Ingredient/
Supplier reference, Supplier lead time, Recipe/BOM, Store reorder policy.

**DERIVABLE:** 최근 메뉴 판매 속도와 재료 소비 속도. Inventory Projection, Stockout Risk,
Reorder Recommendation은 입력은 있으나 계산식은 아직 확정하지 않았다.

**MISSING:** Historical BOM version, supplier lead-time 및 실제 receipt variance history,
Store business hours, 완전한 cold-start Store profile. `area`, `store_size`, `seat_count`,
`menu_mix`은 cold start의 일부 입력일 수 있지만 완전한 profile은 아니다.

Physical Architecture 단계에서 결정할 항목은 Raw/Fact/Gold/Anomaly retention,
schema/version 운영 방식, reference snapshot 배포·동기화, replay orchestration,
Gold serving path, observability metric 및 alert 구현이다. 이 결정들은 Bronze/Silver/
Gold의 책임 경계나 PostgreSQL의 Operational Source of Truth 역할을 바꾸지 않는다.
