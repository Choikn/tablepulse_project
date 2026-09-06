# Forecast / Stockout Risk / Reorder Decision

## 1. 처리 흐름

Decision Service는 현재 상태, 과거 패턴, 현재 운영정보를 결합한다.

```text
DynamoDB Realtime State ─────┐
                             │
Gold Historical Baseline ────┼─→ Decision Service
                             │
PostgreSQL Current Data ─────┘
                             │
                             ├─ Forecast
                             ├─ Expected Depletion
                             ├─ Stockout Risk
                             ├─ Reorder Recommendation
                             └─ Menu Impact
```

Decision Service는 Event를 저장하거나 Historical Baseline을 만드는 Batch Job이 아니다.

Storage 접근과 Decision 계산 사이에는 TRE-40 adapter boundary를 둔다.

```text
DynamoDB inventory_realtime_state → Realtime Adapter
S3 gold/current.json + Athena Gold → Baseline Adapter
PostgreSQL operational state       → Operational Adapter
                                  → TRE-39 normalized domain types
                                  → Decision Core
```

Adapter는 storage 조회와 타입/단위 정규화를 담당한다. Decision Core는 storage key,
S3 location, Athena table, ORM model을 알지 않고 Resolver, Forecast, Risk,
Recommendation만 수행한다.

## 2. Realtime 입력

Ingredient 판단에 사용하는 기본 Realtime 입력은 `inventory_realtime_state`다.

```text
store_id
ingredient_id
current_quantity_projection
recent_consumption_quantity_1h
last_receipt_at
last_applied_sequence
provisional_updated_at
```

입력 예시:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "current_quantity_projection": "8700",
  "unit": "g",
  "recent_consumption_quantity_1h": "1500",
  "last_receipt_at": "2026-09-03T09:48:10+09:00",
  "last_applied_sequence": 1320,
  "settled_sequence": 1300,
  "settled_quantity": "9200",
  "settlement_version": 18,
  "provisional_updated_at": "2026-09-03T10:25:01+09:00"
}
```

매장/HQ 현재 판매 조회에는 `store_realtime_sales`, `store_menu_realtime_sales`를 사용한다.

## 3. Historical 입력

Ingredient Forecast에서는 다음 순서의 Historical Baseline을 사용할 수 있다.

```text
store_ingredient_consumption_baseline
area_ingredient_consumption_baseline
cohort_ingredient_consumption_baseline
```

Store Baseline 입력 예시:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "day_of_week": 4,
  "hour_of_day": 10,
  "avg_consumption_quantity_per_hour": "1825.5",
  "baseline_sample_days": 42,
  "baseline_observation_count": 318,
  "baseline_updated_at": "2026-09-03T05:10:00+09:00",
  "processing_run_id": "gold-20260903-0500"
}
```

Menu Historical 분석에는 대응되는 Store/Area/Cohort Menu Baseline을 사용한다.

## 4. PostgreSQL Current 입력

현재 의사결정에 현재값이 필요한 운영정보는 PostgreSQL에서 읽는다.

대표적으로 다음 종류가 포함된다.

```text
현재 Store/Area 정보
현재 Supplier / Lead Time
현재 Reorder Policy
현재 미입고 Purchase Order
현재 Menu Recipe
```

Gold 계산용 S3 Reference Snapshot과 현재 운영정보를 같은 것으로 취급하지 않는다.

```text
S3 Reference Snapshot
= Historical Batch 계산용

PostgreSQL Current
= 현재 Decision 계산용
```

현재 운영정보를 Decision 입력으로 조합한 형태 예시:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "lead_time_hours": 6,
  "safety_buffer_hours": 2,
  "target_coverage_hours": 24,
  "outstanding_incoming_quantity": "3000"
}
```

이 JSON은 Decision 계산에 필요한 입력 형태를 설명하기 위한 예시이며 PostgreSQL 물리 테이블 하나의 row를 의미하지 않는다.

현재 PostgreSQL schema에서 Purchase Order는 Store/Ingredient당 current record이며
상태는 `ORDERED` 또는 `RECEIVED`다. 부분 입고 수량은 표현하지 않으므로 TRE-40은
`ORDERED`의 전체 발주수량을 outstanding으로 합산하고 `RECEIVED`는 제외한다.
Supplier의 `lead_time_days`는 시간으로 변환한다. Safety buffer와 target coverage는
명시적인 adapter config이며 DB에 존재하지 않는 값을 추측해서 읽지 않는다.

## 5. Baseline Resolver

Ingredient별로 사용할 Historical Baseline을 다음 순서로 찾는다.

```text
STORE
  ↓ 충분하지 않음
AREA
  ↓ 충분하지 않음
COHORT
  ↓ 없음
REALTIME_ONLY
```

Store Baseline은 설정된 최소 History 기간과 Observation 수를 충족할 때 사용한다.

Resolver 결과의 `baseline_source`는 다음 값으로 통일한다.

```text
STORE
AREA
COHORT
REALTIME_ONLY
```

Resolver 결과 예시:

```json
{
  "baseline_source": "STORE",
  "resolved_baseline_quantity_per_hour": "1825.5",
  "baseline_sample_days": 42,
  "baseline_observation_count": 318,
  "baseline_updated_at": "2026-09-03T05:10:00+09:00"
}
```

`REALTIME_ONLY`는 Historical Baseline을 찾지 못했지만 충분한 Realtime 소비정보가 있어 Realtime만으로 판단하는 경우다.

Realtime 정보조차 충분하지 않으면 숫자를 임의 생성하지 않고 `INSUFFICIENT_DATA` 또는 `UNKNOWN` 상태로 반환한다.

## 6. Realtime 소비량과 Forecast Rate

Realtime State가 저장하는 값은:

```text
recent_consumption_quantity_1h
```

이다.

이는 최근 1시간 동안 실제 소비된 수량이다.

Forecast 계산 단계에서는 필요하면 시간당 소비속도로 변환한다.

```text
recent_consumption_rate_per_hour
= recent_consumption_quantity_1h / 1 hour
```

따라서 Realtime State의 원천 측정값과 Forecast Algorithm이 사용하는 Rate를 구분한다.
TRE-40 Realtime Adapter가 이 이름과 단위의 경계를 담당하며, 정확히 1시간 누적값인
현재 storage field는 동일한 수치의 `recent_consumption_rate_per_hour`로 변환한다.
freshness와 storage quality도 adapter에서 정규화하고, Core는 정규화된 quality에 따라
realtime rate 사용 여부를 결정한다.

### Gold Baseline 읽기 계약

TRE-40 Baseline Adapter는 `s3://<lake>/gold/current.json`을 authoritative pointer로
한 번 읽어 run을 고정한다. S3 prefix나 Glue timestamp에서 latest를 추측하지 않는다.
고정된 run의 Store, Area, Cohort ingredient dataset을 각각 Athena point query하고,
가능한 candidate를 모두 Core에 전달한다. STORE → AREA → COHORT 선택은 adapter가
아니라 TRE-39 Resolver 책임이다. Pointer location과 row의 `processing_run_id`가
일치하지 않거나 동일 grain이 둘 이상이면 correctness error다.

현재 Gold는 Parquet run prefix와 Glue candidate table로 publish되므로, 요청마다 전체
Parquet object를 내려받아 scan하지 않고 Athena point query를 사용한다. 이는 MVP
경계이며 향후 serving store로 바뀌어도 Core와 port 계약은 유지한다.

## 7. Forecast

Forecast의 기본 입력은 다음 세 종류다.

```text
현재 예상 재고
+ 최근 실제 소비
+ Historical Baseline
```

MVP에서는 Realtime 소비속도와 선택된 Baseline을 혼합하는 방식으로 Forecast 소비속도를 만든다.

```text
forecast_consumption_rate_per_hour
= α × recent_consumption_rate_per_hour
+ (1 - α) × resolved_baseline_quantity_per_hour
```

`REALTIME_ONLY`에서는 Historical Baseline 없이 Realtime Rate를 사용한다.

Forecast Horizon이 정해지면:

```text
expected_consumption
= forecast_consumption_rate_per_hour × forecast_horizon_hours

expected_quantity
= current_quantity_projection - expected_consumption
```

소비속도가 0보다 크면 예상 소진시각을 계산할 수 있다.

```text
hours_until_depletion
= current_quantity_projection / forecast_consumption_rate_per_hour

expected_depletion_at
= as_of + hours_until_depletion
```

Forecast 결과 JSON 예시:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "as_of": "2026-09-03T10:25:05+09:00",
  "forecast_horizon_minutes": 120,
  "current_quantity": "8700",
  "recent_consumption_rate_per_hour": "1500",
  "resolved_baseline_quantity_per_hour": "1825.5",
  "baseline_source": "STORE",
  "forecast_consumption_rate_per_hour": "1662.75",
  "expected_consumption": "3325.5",
  "expected_quantity": "5374.5",
  "expected_depletion_at": "2026-09-03T15:38:59+09:00",
  "forecast_method": "baseline_blend",
  "forecast_model_version": "rules-v1",
  "algorithm_version": "v1",
  "forecast_status": "OK"
}
```

숫자는 구조 설명을 위한 예시다. 실제 α와 Forecast Horizon은 설정값으로 결정한다.

## 8. Stockout Risk

Risk의 기본 계산 단위는:

```text
store_id + ingredient_id
```

이다.

현재 재고가 이미 0 이하라면 `OUT_OF_STOCK`, 예상 소진시각이 현재 Lead Time 안에 들어오면 `CRITICAL`, Lead Time보다 늦지만 `Lead Time + Safety Buffer` 안에 들어오면 `HIGH`, 그보다 여유가 있으면 `NORMAL`, 판단할 데이터가 부족하면 `UNKNOWN`을 반환한다.

Risk 결과 예시:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "as_of": "2026-09-03T10:25:05+09:00",
  "current_quantity": "8700",
  "forecast_consumption_rate_per_hour": "1662.75",
  "expected_depletion_at": "2026-09-03T15:38:59+09:00",
  "lead_time_hours": 6,
  "safety_buffer_hours": 2,
  "risk_level": "CRITICAL",
  "risk_reason": "EXPECTED_DEPLETION_WITHIN_LEAD_TIME",
  "algorithm_version": "v1"
}
```

## 9. Reorder Recommendation

Recommendation은 다음 값을 이용한다.

```text
current_quantity_projection
forecast_consumption_rate_per_hour
expected_depletion_at
lead_time_hours
safety_buffer_hours
target_coverage_hours
outstanding_incoming_quantity
```

권장 발주시각:

```text
recommended_order_at
= expected_depletion_at
- lead_time
- safety_buffer
```

목표 재고량:

```text
target_quantity
= forecast_consumption_rate_per_hour
× target_coverage_hours
```

권장 발주량:

```text
recommended_order_quantity
= max(
    0,
    target_quantity
    - current_quantity_projection
    - outstanding_incoming_quantity
  )
```

Recommendation 결과 예시:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "as_of": "2026-09-03T10:25:05+09:00",
  "stockout_risk": "CRITICAL",
  "current_quantity": "8700",
  "outstanding_incoming_quantity": "3000",
  "lead_time_hours": 6,
  "target_coverage_hours": 24,
  "recommended_order_at": "2026-09-03T07:38:59+09:00",
  "recommended_order_quantity": "28206",
  "reason": "PROJECTED_STOCK_BELOW_TARGET_COVERAGE",
  "forecast_method": "baseline_blend",
  "forecast_model_version": "rules-v1",
  "algorithm_version": "v1"
}
```

Recommendation은 자동 Purchase Order 생성 명령이 아니다. Store Manager가 승인, 수정 또는 거절하는 Decision Input이다.

## 10. Ingredient Risk → Menu Impact

품절 판단의 기본 단위는 Ingredient다.

```text
store_id + ingredient_id
        │
        ▼
Ingredient Risk
```

현재 `menu_recipe`를 이용해 해당 Ingredient를 필요로 하는 Menu를 찾는다.

```text
Ingredient Risk
      +
Current Menu Recipe
      │
      ▼
Affected Menus
```

Menu Impact 결과 예시:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "risk_level": "CRITICAL",
  "affected_menus": [
    {
      "menu_id": "menu_burger_001"
    },
    {
      "menu_id": "menu_burger_002"
    }
  ]
}
```

MVP에서는 Menu별 독립적인 Stockout Forecast를 다시 만들지 않는다. Ingredient Risk를 기준으로 영향을 받는 Menu를 연결한다.

## 11. Store Current View

Store Manager가 보는 현재 조회는 Decision 결과와 Realtime State를 조합한다.

응답 형태 예시:

```json
{
  "store_id": "store_001",
  "as_of": "2026-09-03T10:25:05+09:00",
  "sales": {
    "recent_order_count_5m": 7,
    "today_order_count": 184,
    "today_sales_amount": 2148000
  },
  "inventory_decisions": [
    {
      "ingredient_id": "ingredient_beef",
      "current_quantity": "8700",
      "unit": "g",
      "recent_consumption_quantity_1h": "1500",
      "forecast_consumption_rate_per_hour": "1662.75",
      "expected_depletion_at": "2026-09-03T15:38:59+09:00",
      "risk_level": "CRITICAL",
      "recommended_order_at": "2026-09-03T07:38:59+09:00",
      "recommended_order_quantity": "28206",
      "affected_menu_ids": ["menu_burger_001", "menu_burger_002"]
    }
  ]
}
```

이 JSON은 Store Current API의 구현 방향을 보여주는 예시다. 정확한 API Response Contract는 기존 Serving Contract와 최종 정합성을 맞춘 뒤 확정한다.

## 12. HQ Current View

HQ도 현재 상태를 볼 수 있어야 한다.

여러 Store의 Decision 결과와 Realtime Sales를 집계한다.

```text
Store Decision Results
+ Store Realtime Sales
+ Menu Realtime Sales
        │
        ▼
HQ Current View
```

응답 형태 예시:

```json
{
  "as_of": "2026-09-03T10:25:05+09:00",
  "store_count": 24,
  "risk_summary": {
    "out_of_stock_store_count": 1,
    "critical_store_count": 4,
    "high_store_count": 7,
    "reorder_required_ingredient_count": 19,
    "nearest_expected_depletion_at": "2026-09-03T11:42:00+09:00"
  },
  "today_sales": {
    "order_count": 4281,
    "sales_amount": 48723000
  },
  "stores": [
    {
      "store_id": "store_001",
      "critical_ingredient_count": 2,
      "high_ingredient_count": 3,
      "today_order_count": 184,
      "today_sales_amount": 2148000
    }
  ]
}
```

이 Current View를 장기 Historical Gold와 동일한 데이터로 취급하지 않는다.

## 13. HQ Historical View

장기 분석은 Silver/Gold History를 사용한다.

```text
Realtime / Decision
= 지금 어떤 상황인가?

Historical Gold
= 장기간 어떤 패턴이 있었는가?
```

HQ 화면은 두 종류의 데이터를 함께 사용할 수 있지만 계산 경로와 freshness가 다르다.

## 14. Freshness와 데이터 부족

Decision 결과는 입력 Realtime State가 너무 오래됐으면 정상적인 현재값처럼 제공하지 않아야 한다.

최소한 다음을 구분할 수 있어야 한다.

```text
정상 Realtime State
Stale Realtime State
Historical Baseline 부족
Realtime + Historical 모두 부족
```

데이터가 부족한 경우 응답 예시:

```json
{
  "store_id": "store_009",
  "ingredient_id": "ingredient_beef",
  "as_of": "2026-09-03T10:25:05+09:00",
  "baseline_source": "REALTIME_ONLY",
  "forecast_status": "INSUFFICIENT_DATA",
  "expected_depletion_at": null,
  "risk_level": "UNKNOWN",
  "recommended_order_at": null,
  "recommended_order_quantity": null
}
```

## 15. 향후 ML 확장

MVP Forecast는 규칙 기반 Baseline Blend를 사용한다.

향후 ML Forecast로 교체하더라도 Store/HQ가 사용하는 결과 Contract 자체는 최대한 유지한다.

최소한 다음 lineage를 통해 어떤 방식으로 결과가 만들어졌는지 구분한다.

```text
forecast_method
forecast_model_version
algorithm_version
```

따라서 Serving Layer는 Forecast 구현 방식과 API Consumer를 직접 결합하지 않는다.
