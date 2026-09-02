# TABLEPULSE Data Product Serving Contract

## 1. 목적

이 문서는 Store/HQ API가 **조회 시점의 최신 Forecast / Stockout Risk / Reorder Recommendation**을 계산하기 위해 사용하는 기술 계약을 정의한다.

책임은 다음처럼 분리한다.

```text
Flink Realtime Primitive
+ Batch Gold Baseline
+ PostgreSQL Operational / Reference
        ↓
Serving / Decision Layer
        ↓
Forecast
Expected Depletion
Stockout Risk
Reorder Recommendation
```

Flink는 realtime primitive와 correctness state를 유지하고, Batch는 historical baseline과 analytical data를 만든다. 최종 사용자용 risk/recommendation을 Batch 실행 시점 값으로 고정하지 않는다.

Linear/GitHub Issue는 구현 목표·의존성·Acceptance Criteria를 추적한다. Forecast/Cold Start/Risk/Recommendation의 상세 기술 계약은 이 문서가 Source of Truth다.

## 2. 입력 계약

### 2.1 Realtime Primitive

Inventory grain:

```text
store_id + ingredient_id
```

최소 입력:

- `current_quantity_projection`
- `recent_consumption_rate_1h`
- `last_receipt_at`
- `last_applied_sequence`
- `settled_sequence`
- `settlement_version`
- `provisional_updated_at`
- realtime freshness / correctness status

Sales primitive:

- `recent_order_count_5m`
- `today_order_count`
- `today_sales_amount`
- `today_menu_sales`

`current_quantity_projection`은 serving projection이며 PostgreSQL Operational Current Truth를 대체하지 않는다.

### 2.2 Batch Gold Baseline

Ingredient baseline은 최소 다음 grain을 지원한다.

```text
STORE  = store_id + ingredient_id + day_of_week + hour_of_day
AREA   = area_id + ingredient_id + day_of_week + hour_of_day
COHORT = cohort_key + ingredient_id + day_of_week + hour_of_day
```

Menu baseline도 같은 방식으로 store/area/cohort grain을 지원한다.

Baseline row 최소 metadata:

- `baseline_rate`
- `baseline_source`
- `baseline_sample_days`
- `baseline_observation_count`
- `baseline_updated_at`
- `processing_run_id`

### 2.3 Operational / Reference

Decision 계산에 필요한 current/reference 입력:

- supplier `lead_time_hours`
- store reorder policy
- outstanding purchase order quantity
- store `area_id`
- area `commercial_type`
- store size / seat count
- `menu_recipe`

일반 Store API 조회마다 PostgreSQL inventory를 읽어 realtime path를 직렬화하지 않는다. 운영 truth 검증이나 degraded recovery가 필요할 때 별도 경로에서 비교한다.

## 3. Cold Start Baseline Resolver

기본 fallback:

```text
STORE_BASELINE
  ↓ insufficient
AREA_BASELINE
  ↓ insufficient
COHORT_BASELINE
  ↓ unavailable
REALTIME_ONLY
```

### 3.1 Store 충분성

다음 config로 판정한다.

- `MIN_STORE_HISTORY_DAYS`
- `MIN_STORE_OBSERVATIONS`

둘 중 필요한 정책을 만족하지 않으면 STORE baseline을 사용하지 않는다.

### 3.2 Area baseline

동일 `area_id`의 historical observations로 계산한다. 표본이 최소 기준보다 작으면 COHORT로 내려간다.

### 3.3 Cohort v1

MVP에서는 ML similarity를 사용하지 않는다.

```text
cohort_key
= commercial_type
+ store_size_bucket
+ seat_count_bucket
```

동일 cohort baseline이 없거나 표본이 부족하면 REALTIME_ONLY를 사용한다.

### 3.4 Realtime-only

자기 historical / area / cohort baseline이 없지만 recent rate가 존재하면:

```text
resolved_baseline_rate = null
baseline_source = REALTIME_ONLY
forecast_rate = recent_rate
```

recent rate와 baseline이 모두 없으면:

```text
forecast_status = INSUFFICIENT_DATA
```

개장 직후 recent observation이 부족하지만 AREA/COHORT baseline이 있으면 baseline-only forecast를 허용한다.

## 4. Forecast Provider v1

MVP provider:

```text
BaselineBlendForecastProvider
```

둘 다 존재할 때:

```text
forecast_rate
= alpha * recent_consumption_rate_1h
+ (1 - alpha) * resolved_baseline_rate
```

`alpha`는 config이며 Dataset schema에 상수로 고정하지 않는다.

Fallback:

```text
recent 있음 + baseline 없음
→ forecast_rate = recent

recent 없음 + baseline 있음
→ forecast_rate = baseline

둘 다 없음
→ INSUFFICIENT_DATA
```

결과 lineage:

- `baseline_source`
- `forecast_method`
- `forecast_model_version`
- `algorithm_version`

향후 ML은 `ForecastProvider` 구현만 교체하고 downstream 계약을 유지한다.

## 5. Inventory Forecast

입력:

- `current_quantity`
- `forecast_rate`
- `forecast_horizon_hours`

계산:

```text
expected_consumption
= forecast_rate * forecast_horizon_hours

expected_quantity
= current_quantity - expected_consumption
```

`forecast_rate > 0`이면:

```text
hours_to_depletion
= current_quantity / forecast_rate

expected_depletion_at
= as_of + hours_to_depletion
```

`forecast_rate = 0`이면 `expected_depletion_at = null`이다.

`current_quantity <= 0`이면 재고 예측보다 먼저 `OUT_OF_STOCK`을 반환한다.

## 6. Stockout Risk v1

제품 UI에는 하나의 `stockout_risk`만 제공한다.

```text
OUT_OF_STOCK
current_quantity <= 0

CRITICAL
hours_to_depletion <= lead_time_hours

HIGH
hours_to_depletion <= lead_time_hours + safety_buffer_hours

NORMAL
otherwise

UNKNOWN
forecast_status != READY
```

`safety_buffer_hours`는 policy/config다.

Risk는 ingredient grain이 authoritative하다.

## 7. Reorder Recommendation v1

```text
recommended_order_at
= expected_depletion_at
- lead_time_hours
- safety_buffer_hours
```

목표 수량:

```text
target_quantity
= forecast_rate * target_coverage_hours
```

권장 발주량:

```text
recommended_quantity
= max(
    0,
    target_quantity
    - current_quantity
    - outstanding_incoming_quantity
)
```

`outstanding_incoming_quantity`는 생성된 PO 중 receipt로 아직 충족되지 않은 수량이다.

TABLEPULSE는 자동 PO를 생성하지 않는다.

## 8. Menu Risk 표현

현재 정확한 Forecast/Risk grain은 ingredient다.

Store UI의 `2시간 내 품절 위험 메뉴`는 MVP에서 다음처럼 생성한다.

```text
Ingredient Risk
+ menu_recipe
→ affected menus
```

이는 menu별 독립 수요를 모델링한 정교한 menu stockout forecast가 아니다. UI/API naming과 설명에서 이 차이를 숨기지 않는다.

## 9. Freshness / Correctness

Decision API는 source별 freshness를 구분한다.

- realtime primitive freshness
- baseline freshness
- reference/policy freshness

다음 상태에서는 결과를 degraded/stale로 표시할 수 있다.

- realtime projection freshness breach
- unresolved sequence gap
- reconciliation FAIL
- baseline missing

Batch baseline이 오래됐더라도 realtime primitive가 정상이라면 조회 시 forecast/risk를 다시 계산한다.

## 10. 응답 계약

최소 response fields:

```text
store_id
ingredient_id
as_of
current_quantity
recent_consumption_rate_1h
baseline_rate
baseline_source
baseline_sample_days
baseline_observation_count
forecast_consumption_rate
forecast_horizon_minutes
expected_consumption
expected_quantity
expected_depletion_at
stockout_risk
lead_time_hours
recommended_order_at
recommended_order_quantity
forecast_method
forecast_model_version
algorithm_version
forecast_status
provisional_updated_at
```

추가 operational metadata는 Store UI 응답에서 숨기고 Admin/trace 경로에서 노출한다.

## 11. HQ Read Model

HQ current summary는 Store Decision 결과를 상위 grain으로 aggregate할 수 있다.

최소 후보:

- store별 HIGH/CRITICAL ingredient count
- nearest expected depletion
- reorder required count
- today order/sales primitive
- sales vs resolved baseline

장기 historical HQ 분석은 Gold/Athena가 담당한다.

## 12. ML 확장 계약

```text
ForecastInput
    ↓
ForecastProvider
    ↓
ForecastOutput
    ↓
Risk / Recommendation
```

현재:

```text
BaselineBlendForecastProvider v1
```

향후:

```text
LinearRegressionForecastProvider
GradientBoostingForecastProvider
Future ML Provider
```

ML feature를 Silver Fact schema에 직접 추가하지 않는다. Feature/target dataset은 Silver history와 reference에서 파생한다.

## 13. 테스트 최소 집합

Cold Start:

- STORE 충분 → STORE
- STORE 부족 / AREA 충분 → AREA
- AREA 부족 / COHORT 충분 → COHORT
- baseline 없음 / recent 있음 → REALTIME_ONLY
- baseline/recent 없음 → INSUFFICIENT_DATA

Forecast:

- recent + baseline blend
- baseline only
- realtime only
- zero rate
- zero/negative inventory

Risk:

- OUT_OF_STOCK / CRITICAL / HIGH / NORMAL / UNKNOWN 경계

Recommendation:

- outstanding PO 차감
- incoming으로 충분하면 권장량 0
- 자동 PO 미생성

Freshness:

- stale realtime
- unresolved sequence/reconciliation 상태의 degraded 결과

## 14. Historical Baseline Bootstrap Path

첫 Store/Area/Cohort baseline을 만드는 Historical Batch smoke 경로는 `docs/historical-batch-smoke-runbook.md`를 따른다.

```text
Historical events.jsonl
→ Historical Bronze
→ Silver Canonical Facts
→ Store / Area / Cohort Baseline
→ Baseline Reader
→ Baseline Resolver
→ Decision Service
```

신규 매장은 별도 serving pipeline을 만들지 않는다. 동일 Decision Service에서 baseline source만 `STORE → AREA → COHORT → REALTIME_ONLY`로 degrade한다.
