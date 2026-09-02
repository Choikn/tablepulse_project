# TABLEPULSE Data Platform 논리 모델

## 1. 목적과 책임 경계

이 문서는 TABLEPULSE의 Operational / Bronze / Silver / Gold / Realtime Serving / Operations 데이터 책임을 정의한다. 상세 Column/Type/Null/Validation Rule은 [`data-platform-canonical-schemas.md`](data-platform-canonical-schemas.md)가 Source of Truth다.

```text
PostgreSQL       = Operational Current Truth
Bronze           = Received Event History + Official Replay Source
Silver           = Canonical Atomic Business Fact History
Gold             = Historical Baseline + HQ Analytical Data
Realtime Serving = 최신 Realtime Primitive
Decision Layer   = Realtime + Gold + Operational Reference를 조합한 현재 의사결정 값
Operations       = Pipeline Health + Data Quality + Recovery History
```

Gold와 Realtime Serving은 같은 결과를 두 벌 계산하지 않는다.

```text
Flink Realtime Primitive
+ Batch Gold Baseline
+ Operational Reference / Current State
        ↓
Serving / Decision Layer
        ↓
Current Forecast
Expected Depletion
Stockout Risk
Reorder Recommendation
```

Store Manager는 위 Hybrid Decision Data를 사용한다. HQ Manager는 Store/HQ analytical result를 사용한다. Data Engineer는 Business Data Product와 분리된 operations data를 사용한다.

## 2. 입력 Contract와 공통 처리 원칙

현재 입력은 `restaurant-contract`의 EventEnvelope v1 (`domain="restaurant"`, `schema_version="1.0"`)이다.

| Envelope field | 의미 | Platform 처리 |
| --- | --- | --- |
| `event_id` | business Event identity | Silver event-level Dedup key |
| `event_type` | Event 종류 | transformer / Canonical Fact 선택 |
| `schema_version` | Event Contract version | Bronze 원본 보존 + transformer 지원 여부 판단 |
| `domain` | business domain | v1은 `restaurant` |
| `occurred_at` | business event time | event-time 분석 기준 |
| `run_id` | producer run lineage | Historical/Realtime run 추적 |
| `source` | 최초 logical producer | `historical-generator` 또는 `backend` |
| `data` | Event별 business payload | Canonical Fact 변환 |

`source`는 transport metadata가 아니라 EventEnvelope required field다. Kinesis/Firehose/S3는 이 값을 변경하지 않는다. `ingested_at`은 플랫폼 유입 시각이며 EventEnvelope required field가 아니다.

Delivery는 at-least-once이며 business order는 transport order가 아니라 business sequence로 검증한다.

## 3. Bronze — Raw History / Replay

Bronze grain은 수신 arrival 1건이다. duplicate/out-of-order도 그대로 보존한다.

Bronze에서 하지 않는 것:

* event_id dedup
* sequence reorder
* BOM join
* inventory state 재계산
* business aggregation
* forecast/risk/recommendation

Bronze는 Silver/Gold/Reconciliation/Replay의 공식 raw source다.

## 4. Silver — Canonical Atomic Business Facts

Silver는 Event를 분석 가능한 원자 단위 Business Fact로 정규화한다.

| Source Event | Silver Fact |
| --- | --- |
| `order_created` | `fact_order`, `fact_order_item` |
| `inventory_consumed` | `fact_inventory_movement` |
| `purchase_order_created` | `fact_purchase_order` |
| `inventory_received` | `fact_receipt`, `fact_inventory_movement` |

핵심 identity/order 원칙:

```text
event_id
→ Dedup identity

store_id + ingredient_id
→ Inventory business stream

inventory_sequence
→ Inventory mutation order

purchase_order_id
→ PO business stream

purchase_order_sequence
→ PO lifecycle order
```

실제 Ingredient consumption의 authoritative analytical fact는 `fact_inventory_movement`다. `fact_order_item × menu_recipe`는 theoretical demand/attribution/reconciliation 용도이며 actual consumption을 대체하지 않는다.

## 5. Realtime Serving — Flink Primitive

Flink는 Silver 전체나 장기 baseline을 만들지 않는다. 빠르게 변하는 current primitive와 correctness/correction state만 유지한다.

### Inventory grain: `store_id + ingredient_id`

최소 primitive:

* `current_quantity_projection`
* `recent_consumption_rate_1h`
* `last_receipt_at`
* `last_applied_sequence`
* `provisional_updated_at`

기본 의미:

```text
current_quantity_projection
= settled_quantity + cutoff 이후 contiguous live delta

recent_consumption_rate_1h
= 최근 1시간 CONSUMPTION 수량 합계 / 1h
```

`inventory_received`는 current quantity와 `last_receipt_at`에는 반영하지만 consumption rate에는 포함하지 않는다.

### Sales primitive

최소 후보:

* `recent_order_count_5m`
* `today_order_count`
* `today_sales_amount`
* `today_menu_sales`

이 값들은 DynamoDB의 재생성 가능한 serving projection이며 PostgreSQL Operational Current Truth를 대체하지 않는다.

## 6. Gold — Historical Baseline / Analytical Data

Gold는 빠르게 변하는 current state보다 History에서 얻는 느리게 변하는 지식과 HQ analytical result를 저장한다.

### Store baseline

```text
store_menu_sales_baseline
store_ingredient_consumption_baseline
```

기본 grain:

```text
store + menu/ingredient + day_of_week + hour_of_day
```

### Area baseline

```text
area_menu_sales_baseline
area_ingredient_consumption_baseline
```

기본 grain:

```text
area + menu/ingredient + day_of_week + hour_of_day
```

### Similar-Store Cohort baseline

MVP cohort:

```text
commercial_type
+ store_size_bucket
+ seat_count_bucket
```

Dataset:

```text
cohort_menu_sales_baseline
cohort_ingredient_consumption_baseline
```

### HQ analytical result

최소 후보:

* `hq_store_daily_performance`
* `hq_store_risk_summary`
* `hq_menu_sales_summary`

UI 구현은 Later일 수 있지만 데이터 계약은 지금 고려한다.

## 7. Cold Start Baseline Resolution

신규 매장 또는 자기 history가 부족한 매장은 다음 fallback을 사용한다.

```text
STORE_BASELINE
  ↓ insufficient
AREA_BASELINE
  ↓ insufficient
SIMILAR_STORE_BASELINE
  ↓ unavailable
REALTIME_ONLY
```

Store baseline 충분성 기준은 `MIN_STORE_HISTORY_DAYS`, `MIN_STORE_OBSERVATIONS` 같은 algorithm config로 관리한다.

개장 직후 realtime observation도 부족하면 Area/Cohort baseline만으로 초기 forecast를 시작할 수 있다. realtime observation이 쌓이면 recent signal을 blend하고, 자기 history가 충분해지면 Store baseline으로 전환한다.

Baseline에는 최소 provenance를 남긴다.

```text
baseline_source
baseline_sample_days
baseline_observation_count
baseline_updated_at
```

Cold Start는 별도 downstream 알고리즘이 아니라 Baseline Resolver의 input 선택 문제로 다룬다.

## 8. Hybrid Decision Data

점주가 보는 Forecast/Risk/Recommendation은 Batch 실행 시점 값으로 고정하지 않는다.

MVP Forecast:

```text
forecast_rate
= α × recent_consumption_rate
+ (1 - α) × resolved_baseline_rate
```

`α`와 최소 표본 기준은 algorithm config다.

```text
expected_consumption
= forecast_rate × forecast_horizon

expected_quantity
= current_quantity - expected_consumption

expected_depletion_hours
= current_quantity / forecast_rate
```

MVP Stockout Risk:

```text
CRITICAL: expected_depletion_hours <= lead_time_hours
HIGH:     expected_depletion_hours <= lead_time_hours + safety_buffer_hours
NORMAL:   otherwise
```

Recommendation은 outstanding incoming quantity를 고려한다.

```text
recommended_quantity
= max(0,
      target_quantity
      - current_quantity
      - outstanding_incoming_quantity)
```

`outstanding_incoming_quantity`는 Purchase Order와 Receipt lifecycle에서 계산한다.

최종 결과에는 최소 다음 lineage를 남긴다.

```text
baseline_source
forecast_method
forecast_model_version
algorithm_version
```

## 9. ML 확장 원칙

Forecast Provider만 교체 가능하게 한다.

```text
Baseline Blend ──────┐
Linear Regression ───┼→ Forecast Contract → Risk → Recommendation
Future ML Model ─────┘
```

Silver에 ML feature를 억지로 넣지 않는다. Feature/Target Dataset은 Silver history에서 재구성한다.

예시 target:

```text
consumption_next_2h
```

예시 features:

```text
recent_consumption_1h
recent_consumption_3h
day_of_week
hour_of_day
store_id
area_id
commercial_type
store_size
seat_count
historical_baseline_rate
```

## 10. Replay / Correctness / Observability

Replay는 Bronze → Silver → Gold 순으로 rebuild한다. 동일 Raw 입력과 동일 transformation/reference input이면 deterministic 결과를 만들어야 한다.

Business Data Product와 Operations Data Product는 분리한다.

Operations 최소 관측 항목:

* ingestion / processing count
* ingestion / processing / end-to-end latency
* Bronze/Silver freshness
* duplicate / reject
* sequence gap / out-of-order / stale / conflict
* reconciliation result
* settlement history
* processing run
* replay success/failure

Reconciliation/Settlement의 current state 기본식은 다음과 같다.

```text
Current Serving State
= Settled Base + Cutoff 이후 Live Delta
```

## 11. 현재 데이터와 Data Gap

**AVAILABLE / DERIVABLE NOW**

* 4종 Event
* actual inventory consumption
* current/recent realtime inventory primitive
* recent menu sales
* Store/Area/Menu/Ingredient/Supplier reference
* Recipe/BOM
* Purchase Order / Receipt lifecycle
* Store/Area/Cohort baseline
* baseline-blend Forecast
* Expected Depletion / Stockout Risk / Reorder Recommendation

**MISSING / LATER**

* Historical BOM version
* Historical supplier lead-time history
* actual receipt variance history
* Store business hours
* weather/external feature
* ML-based similarity / advanced forecast model

`area`, `commercial_type`, `store_size`, `seat_count`은 MVP Cold Start cohort에 사용할 수 있으며 향후 ML feature로도 재사용할 수 있다.
