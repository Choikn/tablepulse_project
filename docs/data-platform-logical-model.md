# TABLEPULSE Data Platform 논리 모델

## 설계 원칙과 책임 경계

매장 관리자는 현재 재고, 최근 메뉴 판매·재료 소비 속도, 예상 소진 시점,
Stockout Risk, 발주 Recommendation을 확인해야 한다. Recommendation은 자동
Purchase Order가 아니며 manager가 approve, modify, reject하는 입력이다.

```text
PostgreSQL = 현재 실제 운영 상태의 Source of Truth
Bronze     = 실제 수신한 Event History + 공식 Analytical Replay Source
Silver     = Canonical Atomic Business History
Gold       = Store Manager용 집계·파생·예측 결과
Operations = Pipeline Health + Data Quality
```

비즈니스 집계는 `occurred_at`을 기준으로 한다. Silver와 Gold는 PostgreSQL의
Operational Source of Truth를 대체하지 않는다.

## 실제 Source Event 카탈로그

| Event | 실제 Payload와 의미 | Producer | Silver 매핑 |
| --- | --- | --- | --- |
| `order_created` | `order_id`, `store_id`, 중복 없는 `items[{menu_id,quantity,unit_price}]`, `total_amount`를 갖는 확정 Order | Historical, Realtime Backend Outbox | `fact_order`, `fact_order_item` |
| `inventory_consumed` | 실제 aggregate 재고 mutation과 `inventory_sequence` | Historical, Backend Outbox | `fact_inventory_movement` |
| `purchase_order_created` | PO 정보와 `purchase_order_sequence` | Historical, Backend Outbox | `fact_purchase_order` |
| `inventory_received` | Receipt, 재고 mutation, 두 Sequence | Historical, Backend Outbox | `fact_receipt`, `fact_inventory_movement` |

`event_id`는 duplicate delivery 식별자다. `inventory_sequence`는
`(store_id, ingredient_id)` 단위 Inventory Mutation version이고,
`purchase_order_sequence`는 `purchase_order_id` 단위 lifecycle version이다.
둘 다 delivery order가 아니다.

## Bronze 논리 모델

Bronze는 Data Platform이 실제 수신한 Event를 원형에 가깝게 보존한다. duplicate와
out-of-order Event도 삭제하거나 재정렬하지 않는다. Bronze에서는 Dedup, Sequence
정렬, BOM Join, Business Aggregation, Current State 계산을 수행하지 않는다.
Bronze는 Silver와 Gold를 재생성하기 위한 공식 Analytical Replay Source다.

### `bronze_event` — 수신 가능한 Envelope 1건

| Column | Type | Null 여부 | 의미 / Key |
| --- | --- | --- | --- |
| bronze_event_id | STRING | no | ingestion-record key |
| event_id, event_type, schema_version, domain | STRING | no | Envelope 추출 값 |
| occurred_at, ingested_at | TIMESTAMP | no | 비즈니스 발생 시각; 수신 시각 |
| source | STRING | no | `HISTORICAL` 또는 `REALTIME` |
| run_id | STRING | yes | Lineage |
| raw_event | JSON | no | 손실 없는 Envelope |
| raw_payload | JSON | yes | 원본 transport 표현 |

### `bronze_event_reject` — 처리 불가능한 수신 1건

`reject_id`, `raw_payload`, `ingested_at`, `source`, nullable Event 식별자,
`error_type`, `error_reason`, `replay_status`, `replayed_at`을 보존한다. parse,
unknown event type, unsupported schema, contract validation, invalid value Reject는
수정 후 Replay할 수 있도록 버리지 않는다.

## Silver Canonical Fact 모델

Silver는 단순 JSON 정제 계층이 아니다. Bronze의 Event 표현을 분석 가능한 원자
단위 Canonical Business Fact로 변환한다. `event_id` 기준 Dedup으로 같은 Bronze
입력을 다시 처리해도 같은 결과가 나와야 한다. 같은 stream/Sequence를 다른
`event_id`가 주장하면 duplicate가 아니라 `sequence_conflict`다. gap이 있어도
Fact를 버리지 않고 anomaly를 기록하며 누락 Event 도착 시 재평가한다.

| Dataset / Grain | 핵심 Schema / Key | Lineage와 Sequence |
| --- | --- | --- |
| `fact_order` / Order 1건 | `order_id` Business Key; store, total_amount, item_count, time, event_id Dedup, source/run | `order_created`; row key event_id |
| `fact_order_item` / Order Item 1건 | `order_item_key`=`event_id:menu_id`; order/store/menu, quantity, unit_price, line_amount | items explode; Contract가 menu 중복 금지 |
| `fact_inventory_movement` / store-ingredient mutation 1건 | `movement_key`=event_id; store, ingredient, inventory_sequence, type, quantity_delta, remaining_quantity, nullable order/PO | consume=`CONSUMPTION,-quantity`; receipt=`RECEIPT,+quantity` |
| `fact_purchase_order` / PO 1건 | PO Business Key; store/supplier/ingredient, ordered quantity/unit, expected_at, PO sequence, status | 생성 Event가 `ORDERED` 설정 |
| `fact_receipt` / Receipt 1건 | `receipt_key`=event_id; PO/store/supplier/ingredient, received quantity/unit, 두 Sequence | `inventory_received`; Receipt Movement도 생성 |

Reference Dataset은 `dim_store`, `dim_area`, `dim_menu`, `dim_ingredient`,
`dim_supplier`, `store_menu`, `menu_recipe`, `store_reorder_policy`다. 실제 seed가
Store size/seats, Area demand index, Supplier lead time, Recipe/BOM, reorder policy를
제공한다. 이는 current snapshot이며 자동 SCD2가 아니다. Historical BOM과
lead-time history는 Data Gap이다.

## Gold — Store Manager MVP

Gold는 Silver의 단순 복사가 아니라 Store Manager의 질문에 바로 답하는
집계·파생·예측 데이터다.

| Dataset / Grain | 제공 값 | Silver Lineage | Freshness |
| --- | --- | --- | --- |
| `store_recent_menu_sales` / store-menu-window | quantity sold, order count, sales amount, hourly rate, nullable baseline/change | Order Item | Near-Realtime |
| `store_ingredient_consumption_rate` / store-ingredient-window | consumed quantity, hourly rate | consumption Movement | Near-Realtime |
| `store_inventory_projection` / store-ingredient-as-of-horizon | observed/expected quantity, nullable depletion time | latest Movement + baseline | Hybrid |
| `store_stockout_risk` / store-ingredient-as-of-horizon | projection, lead-time hours, risk score/level | projection + lead time | Near-Realtime/Hybrid |
| `store_reorder_recommendation` / store-ingredient-as-of | observed quantity, depletion, order time/quantity, risk, reason | risk + reorder policy | Near-Realtime/Hybrid |

`observed_quantity`는 Event-derived Analytical Observation이다. PostgreSQL 재고를
대체하지 않는다. 실제 Movement는 소비의 authoritative analytical fact이고,
Order Item × Recipe는 theoretical demand·attribution·reconciliation 입력이다.

## Lineage, Replay, Time Semantics

```text
order_created            → fact_order + fact_order_item
inventory_consumed       → fact_inventory_movement
purchase_order_created   → fact_purchase_order
inventory_received       → fact_receipt + fact_inventory_movement
```

`42, 44, 43, 42 duplicate`는 Bronze에 네 arrival로 남는다. Silver는 42를
`event_id`로 Dedup하고 44가 먼저 왔을 때 43 gap을 기록하며 43 도착 시 재평가한다.
Historical/Realtime은 하나의 Canonical Timeline이다. `source`, `run_id`는 lineage
용도이며 `occurred_at`은 비즈니스 시각, `ingested_at`은 수신 시각,
`processed_at`은 Silver 처리 완료 시각이다.

## Representative Row 예시

```text
Bronze order: e-order-1, order O-1, STORE-001,
  [MENU-001 x2 @9300, MENU-003 x1 @10300], total 28900
fact_order: O-1, STORE-001, item_count 2, total_amount 28900, event e-order-1
fact_order_item: e-order-1:MENU-001, O-1, qty 2, price 9300, line_amount 18600
fact_order_item: e-order-1:MENU-003, O-1, qty 1, price 10300, line_amount 10300
재고 소비 Movement: STORE-001/ING-002, seq 42, delta -380, remaining 7620, order O-1
Receipt + Movement: PO-9, ING-002, received 40000, inventory seq 43, PO seq 2
메뉴 판매 Gold: STORE-001/MENU-001, 60m ending 13:00, qty 12, rate 12/hour
재료 소비 Gold: STORE-001/ING-002, 60m, qty 980, rate 980/hour
Projection: observed 7620, expected 6640, depletion 20:10
Risk: lead time 72h, HIGH
Recommendation: order at 13:00, quantity 32380, reason depletion before lead time
gap anomaly: inventory stream STORE-001/ING-002 expected 43, actual 44
```

## Observability 및 Data Quality

Business Gold와 Platform Operations는 분리한다. Metric group은 ingestion/
processing count와 rate(event type, source, environment), Latency, Freshness,
duplicate/reject, Sequence Quality, Replay 결과다.

- `ingestion_latency = ingested_at - occurred_at`: 발생부터 Bronze 수신까지
- `processing_latency = processed_at - ingested_at`: Bronze 수신부터 Silver 처리까지
- `end_to_end_latency = processed_at - occurred_at`: 발생부터 Silver 처리까지
- `bronze_freshness = now - max(ingested_at)`
- `silver_freshness = now - max(processed_at)`

negative latency는 anomaly다. `ops_data_quality_anomaly`는 anomaly 1건을 Grain으로
하며 anomaly ID/type, nullable Event 식별자, stream type/key, expected/actual
Sequence, detected/occurred/ingested time, source/run, detail을 갖는다.

- `gap`: 예상한 다음 Sequence가 아직 도착하지 않은 상태
- `out-of-order`: 기대 Sequence보다 큰 Sequence가 먼저 도착해 Business Mutation 순서와 실제 도착 순서가 어긋난 상태
- `stale`: 더 최신 Sequence 반영 후 과거 Event가 도착한 상태
- `sequence_conflict`: 다른 `event_id`가 동일 Business Sequence를 주장한 상태

transport 지연은 ingestion latency/Bronze freshness, Silver processor 장애는 Silver
freshness, Outbox retry는 duplicate rate, 유실/지연은 gap, 잘못된 Contract 배포는
reject rate를 높인다. Alert 후보는 zero ingestion, freshness breach,
reject/duplicate 급증, persistent gap, latency 증가, Replay failure다.

## 데이터 가용성, 확정 사항 및 보류된 Physical Architecture

현재 사용할 수 있는 데이터는 다음과 같다.

**AVAILABLE NOW**

* 4종의 Event: `order_created`, `inventory_consumed`, `purchase_order_created`, `inventory_received`
* Order Item의 price snapshot
* 실제 재료 소비 이력(actual consumption)
* Event 기반 Inventory Observation
* Purchase Order Lifecycle
* Store / Area / Menu / Ingredient / Supplier Reference
* Supplier Lead Time
* Recipe/BOM
* Store Reorder Policy

**DERIVABLE**

* 최근 메뉴 판매 속도(sales velocity)
* 재료 소비 속도(consumption rate)

다음 데이터는 현재 보유한 데이터에서 계산할 수 있지만, 계산 방식 자체는 아직 확정하지 않는다.

* Inventory Projection
* Stockout Risk
* Reorder Recommendation

**MISSING**

* Historical BOM Version
* Supplier Lead Time 및 실제 Receipt Variance History
* Store Business Hours
* Cold Start에 필요한 보다 완전한 Store Profile

현재 `area`, `store_size`, `seat_count`, `menu_mix` 등 일부 정보는 존재하므로 Cold Start의 부분적인 입력으로 사용할 수 있지만, 완전한 Cold Start Profile이 갖춰진 상태는 아니다.

Physical Architecture 단계에서는 다음 사항을 결정한다.

* Raw Event Retention
* Schema / Version 관리 정책
* Reference Dataset 배포 및 동기화 방식
* Replay Orchestration
* Gold Serving Path
* Data Quality Anomaly Retention
* Observability Metric 및 Alert 구현 방식

이후의 Physical Architecture와 기술 선택에서도 다음 책임 경계는 유지해야 한다.

```text
PostgreSQL
= 현재 실제 운영 상태의 Source of Truth

Bronze / Silver / Gold
= 분석을 위한 Event History, Canonical Fact, 집계·파생·예측 데이터
```

Silver와 Gold는 PostgreSQL의 Operational State를 대체하거나 새로운 Operational Source of Truth가 되어서는 안 된다.

