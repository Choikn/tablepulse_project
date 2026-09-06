# Reference Snapshot 및 Historical Gold

## 1. 처리 흐름

Gold는 Silver의 과거 Fact를 집계해 평소 판매/소비 패턴을 만든다.

Silver Fact만으로 Area, 상권, Store 규모 같은 기준정보를 알 수 없기 때문에 PostgreSQL Master를 분석용 Reference Snapshot으로 복제해서 사용한다.

```text
PostgreSQL Master
       │
       │ snapshot
       ▼
S3 Reference
       │
       ├────────────┐
       │            │
       │      Silver Facts
       │            │
       └──── JOIN ──┘
              │
              ▼
             Gold
```

Batch가 Gold를 계산할 때 운영 PostgreSQL을 매번 직접 대량 조회하는 구조로 만들지 않는다.

## 2. Reference Snapshot

Reference Snapshot 대상은 Gold 계산에 실제 필요한 Master Data다.

현재 Master Data에서 대표적으로 사용하는 정보는 다음과 같다.

```text
area
store
menu
ingredient
supplier
store_menu
menu_recipe
```

Gold Job은 필요한 Dataset만 읽는다. 예를 들어 Area Baseline을 계산할 때는 `store_id → area_id` 관계가 필요하고, Cohort Baseline에는 Store의 `commercial_type`, `store_size`, `seat_count`가 필요하다.

현재 운영 판단에만 필요한 값은 무조건 Reference Snapshot에 복제하지 않는다. Decision Service에서 현재값이 필요한 데이터는 PostgreSQL Current Data로 읽을 수 있다.

Reference Snapshot의 실제 저장 모습은 Dataset별 JSON/Parquet row로 생각하면 된다. 다음 값은 구조를 보여주는 예시다.

`snapshot_id`는 immutable identifier이며 재사용하거나 같은 ID로 exporter를
동시에 실행하지 않는다. Exporter는 기존 manifest, Store object, Area object 중
하나라도 발견하면 accidental retry/overwrite를 거부한다. 새 snapshot은 Store와
Area dataset을 모두 저장한 뒤 마지막에 `status = COMPLETE` manifest를
publish하며, 이 manifest가 authoritative completion marker다. 기존 AWS
snapshot과의 호환을 위해 status가 없는 legacy manifest도 지원하지만, Gold
resolver는 manifest count뿐 아니라 실제 Store/Area object 존재 여부도 확인한다.

```json
{
  "store_id": "store_001",
  "name": "강남 1호점",
  "area_id": "area_gangnam",
  "store_size": "medium",
  "seat_count": 56,
  "opened_at": "2023-02-11",
  "is_active": true
}
```

`area` Snapshot 예시:

```json
{
  "area_id": "area_gangnam",
  "region": "서울",
  "district": "강남구",
  "commercial_type": "office"
}
```

`menu_recipe` Snapshot은 Menu와 Ingredient의 관계를 row 단위로 저장한다.

```json
{
  "menu_id": "menu_burger_001",
  "ingredient_id": "ingredient_beef",
  "required_quantity": "120",
  "unit": "g"
}
```

## 3. Historical 기간의 Master Data 가정

MVP Historical Simulation 기간에는 분석 결과에 영향을 주는 Master Data가 변하지 않는다고 가정한다.

```text
Store의 Area 변경 없음
Store Size / Seat Count 변경 없음
Commercial Type 변경 없음
Menu 구성 변경 없음
Recipe 변경 없음
Ingredient/Supplier 관계 변경 없음
```

따라서 현재 MVP에서는 하나의 일관된 Master Snapshot으로 Historical 기간 전체를 해석할 수 있다.

향후 과거 기간 중 Master 변경을 지원하면 Reference를 `valid_from / valid_to` 기반 Versioned Reference로 확장하고 Fact의 `occurred_at` 시점에 유효한 Reference와 join한다.

## 4. Ingredient Consumption Baseline

입력 Fact:

```text
fact_inventory_movement
WHERE movement_type = CONSUMPTION
```

Ingredient Consumption Baseline은 세 수준으로 만든다.

```text
store_ingredient_consumption_baseline
area_ingredient_consumption_baseline
cohort_ingredient_consumption_baseline
```

### Store Baseline

Grain:

```text
store_id
+ ingredient_id
+ day_of_week
+ hour_of_day
```

핵심 Metric:

```text
avg_consumption_quantity_per_hour
```

의미는 해당 Store에서 해당 요일/시간대에 Ingredient가 과거 평균적으로 시간당 얼마나 소비됐는가다.

Baseline에는 계산에 사용된 표본 규모와 계산 시점을 함께 기록해 Decision Service가 충분한 History인지 판단할 수 있게 한다.

저장 row 예시:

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

### Area Baseline

Silver Fact의 `store_id`를 Reference Store와 연결해 `area_id`를 얻는다.

```text
fact_inventory_movement.store_id
          │
          ▼
   Reference Store
          │
          ▼
        area_id
```

Grain:

```text
area_id
+ ingredient_id
+ day_of_week
+ hour_of_day
```

핵심 Metric:

```text
avg_consumption_quantity_per_hour
```

저장 row 예시:

```json
{
  "area_id": "area_gangnam",
  "ingredient_id": "ingredient_beef",
  "day_of_week": 4,
  "hour_of_day": 10,
  "avg_consumption_quantity_per_hour": "1762.2",
  "baseline_sample_days": 56,
  "baseline_observation_count": 1420,
  "baseline_updated_at": "2026-09-03T05:10:00+09:00",
  "processing_run_id": "gold-20260903-0500"
}
```

### Cohort Baseline

Store 자체 History와 Area History가 부족한 경우를 위해 비슷한 Store 집단의 패턴을 만든다.

MVP Cohort 기준:

```text
commercial_type
+ store_size_bucket
+ seat_count_bucket
```

Grain:

```text
commercial_type
+ store_size_bucket
+ seat_count_bucket
+ ingredient_id
+ day_of_week
+ hour_of_day
```

핵심 Metric:

```text
avg_consumption_quantity_per_hour
```

저장 row 예시:

```json
{
  "commercial_type": "office",
  "store_size_bucket": "medium",
  "seat_count_bucket": "41_60",
  "ingredient_id": "ingredient_beef",
  "day_of_week": 4,
  "hour_of_day": 10,
  "avg_consumption_quantity_per_hour": "1698.7",
  "baseline_sample_days": 61,
  "baseline_observation_count": 2674,
  "baseline_updated_at": "2026-09-03T05:10:00+09:00",
  "processing_run_id": "gold-20260903-0500"
}
```

## 5. Menu Sales Baseline

입력 Fact:

```text
fact_order_item
```

생성 Dataset:

```text
store_menu_sales_baseline
area_menu_sales_baseline
cohort_menu_sales_baseline
```

Store Grain:

```text
store_id + menu_id + day_of_week + hour_of_day
```

Area Grain:

```text
area_id + menu_id + day_of_week + hour_of_day
```

Cohort Grain:

```text
commercial_type
+ store_size_bucket
+ seat_count_bucket
+ menu_id
+ day_of_week
+ hour_of_day
```

집계할 기본 값은 `fact_order_item.quantity`, 주문 발생 건수, 판매 금액이다. 시간대별 평균 판매량/주문 수/매출을 만들어 현재 판매 상태와 비교할 수 있게 한다.

Store Menu Baseline row 예시:

```json
{
  "store_id": "store_001",
  "menu_id": "menu_burger_001",
  "day_of_week": 4,
  "hour_of_day": 10,
  "avg_quantity_sold_per_hour": "14.8",
  "avg_order_count_per_hour": "11.9",
  "avg_sales_amount_per_hour": "126400",
  "baseline_sample_days": 42,
  "baseline_observation_count": 318,
  "baseline_updated_at": "2026-09-03T05:10:00+09:00",
  "processing_run_id": "gold-20260903-0500"
}
```

Area/Cohort Menu Baseline도 Grain의 Store 부분만 각각 `area_id` 또는 Cohort fields로 바뀌고 동일한 종류의 Metric/Provenance를 가진다.

## 6. Baseline Provenance

각 Baseline에는 최소한 다음 종류의 정보를 유지한다.

```text
baseline_sample_days
baseline_observation_count
baseline_updated_at
processing_run_id
```

이 값들은 Baseline 자체의 값이 아니라 다음을 판단하기 위한 metadata다.

```text
얼마나 많은 과거 데이터로 계산했는가?
언제 계산했는가?
어떤 Batch 실행이 만들었는가?
```

Reference Snapshot을 여러 버전으로 운영하기 시작하면 어떤 Snapshot을 사용했는지도 Batch lineage에 연결한다.

## 7. Baseline과 Realtime의 차이

Gold Baseline은 현재 상태가 아니다.

```text
Gold
avg_consumption_quantity_per_hour = 1800g/h

→ 과거에 이 조건에서 평균적으로 시간당 1800g 소비
```

반면 Realtime의:

```text
recent_consumption_quantity_1h = 2300g
```

은 지금 기준 최근 한 시간 동안 실제로 2300g 소비됐다는 뜻이다.

Decision Service가 두 값을 결합해 현재 Forecast를 만든다.

## 8. HQ Historical Analytics

장기 분석은 Silver/Gold History를 사용한다.

예를 들어 다음 종류의 분석을 만들 수 있다.

```text
Store별 일간 주문/매출 추세
Menu별 판매 추세
Area별 판매/소비 비교
Cohort별 판매/소비 비교
Ingredient 소비 추세
```

HQ Store Daily row 예시:

```json
{
  "business_date": "2026-09-02",
  "store_id": "store_001",
  "order_count": 482,
  "sales_amount": 5284000,
  "menu_quantity_sold": 617,
  "processing_run_id": "gold-20260903-0500"
}
```

현재 Stockout Risk처럼 시시각각 변하는 값은 Historical Gold가 현재값을 대신하지 않는다. 현재 Risk는 Decision Layer에서 계산한다.

## 9. 다음 단계

```text
Gold Baseline ─────────────┐
                           │
Realtime State ────────────┼─→ Decision Service
                           │
PostgreSQL Current Data ───┘
```

Gold는 Decision Service에 Historical Context를 제공한다.

## 10. Periodic Gold 운영 계약 (TRE-31)

Periodic Gold는 특정 Historical `run_id`가 아니라 Canonical Silver 전체를
`[window_start, as_of)` 범위로 재계산한다. 기본 rolling window는 84일이며,
business date/hour와 zero-fill, `opened_at` 제외 규칙은 위 Baseline 계약을
그대로 따른다. 한 실행에서는 PostgreSQL Master를 한 번 Reference Snapshot으로
고정하고 6개 Baseline을 동일 snapshot으로 계산한다.

실행은 다음 순서를 따른다.

```text
Reference Snapshot → Candidate Build → Validation → Publish → Current Gold
```

Candidate는 `gold/<dataset>/runs/<processing_run_id>/`에 먼저 기록한다.
row count, 음수 metric, duplicate grain, lineage를 검증하기 전에는 current
경로를 변경하지 않는다. 빈 window나 validation 실패는 기존 Current Gold를
유지하며, 실행 manifest는 `ops/gold-runs/processing_run_id=<id>/manifest.json`
에 기록한다. 재실행은 같은 `as_of`와 window에서 deterministic 결과를 내야 한다.

Scheduled execution은 기존 Silver scheduler와 하나의 STANDARD Step Functions
workflow를 재사용한다.

```text
EventBridge Scheduler (15:00, 22:00 Asia/Seoul)
→ SilverETL Lambda
→ PeriodicGold Lambda (Silver 성공 후에만 실행)
→ Athena candidate build/validation
→ manifest COMPLETE
→ gold/current.json
```

`SilverETL`이 반환한 resolved `target_date`의 다음 KST 자정을 Gold `as_of`로
사용하여 `[window_start, as_of)`를 결정한다. Gold Lambda invocation의 AWS
request ID로 고유 `processing_run_id`를 만든다. 실행 시작 시 완료된
유효하고 완료된 `postgresql-master` Reference manifest 중 최신 항목을 한 번 resolve하고, 그
`reference_snapshot_id`를 7개 dataset 전체에 고정한다. 최신 판단은
`created_at`을 사용하며 legacy manifest에는 S3 `LastModified`를 사용한다.
Reference export 자체는 별도 운영 절차이고, 완료 snapshot이 하나도 없으면
publish 전에 workflow가 실패한다.

7개 Athena CTAS와 validation이 EXPRESS의 5분 제한을 넘길 수 있어 workflow는
STANDARD다. Silver 실패 시 Gold는 실행되지 않는다. Gold 실패 시 workflow도
실패하며 기존 `gold/current.json`은 유지되거나 verify 실패 시 복원된다.
