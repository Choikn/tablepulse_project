# TABLEPULSE Canonical Dataset Schema

## 1. 목적과 문서 경계

이 문서는 [Logical Model](data-platform-logical-model.md)의 Bronze/Silver/Gold/Realtime Serving/Decision Data를 구현 가능한 Column/Type/Null/Validation Rule로 구체화한다.

Physical storage engine이나 AWS 서비스 선택은 이 문서의 범위가 아니다.

## 2. 공통 규칙

| 규칙 | 정의 |
| --- | --- |
| Logical Type | `STRING`, `INTEGER`, `DECIMAL`, `TIMESTAMP`, `BOOLEAN`, `JSON` |
| Event identity | `event_id`는 Event Dedup identity다. Dataset business key와 같지 않을 수 있다. |
| Time | `occurred_at`=business time, `ingested_at`=platform receipt time, `processed_at`=canonical processing time |
| Decimal | Event Decimal 문자열은 `DECIMAL`로 파싱한다. binary float 금지 |
| Producer lineage | `source`는 EventEnvelope required field이며 `historical-generator` 또는 `backend` |
| Model lineage | Forecast/Decision 결과는 method/model/algorithm version을 기록한다. |

Silver Fact 공통 lineage:

| Column | Type | Null | 의미 |
| --- | --- | --- | --- |
| `event_id` | STRING | no | source Event identity |
| `source` | STRING | no | original logical producer |
| `run_id` | STRING | no | producer run lineage |
| `event_schema_version` | STRING | no | EventEnvelope schema version |
| `ingested_at` | TIMESTAMP | no | platform receipt time |
| `processed_at` | TIMESTAMP | no | canonical transform completion |

## 3. Bronze Ingestion Record

### `bronze_event`

Grain: 수신 arrival 1건.

| Column | Type | Null | Validation |
| --- | --- | --- | --- |
| `bronze_event_id` | STRING | no | arrival마다 고유 |
| `event_id` | STRING | no | Envelope에서 추출, Bronze dedup 금지 |
| `event_type` | STRING | no | supported type |
| `schema_version` | STRING | no | Envelope version |
| `domain` | STRING | no | v1 `restaurant` |
| `occurred_at` | TIMESTAMP | no | timezone-aware event time |
| `ingested_at` | TIMESTAMP | no | platform receipt time |
| `source` | STRING | no | Envelope의 `historical-generator` / `backend` |
| `run_id` | STRING | no | Envelope lineage |
| `raw_event` | JSON | no | lossless normalized EventEnvelope |
| `raw_payload` | JSON | yes | transport 원문이 다를 때 보존 |

`bronze_event_reject`는 reject id, raw payload, ingestion time, nullable Event identifiers, error type/reason, replay status/history를 보존한다.

## 4. Silver Fact Schema

### `fact_inventory_movement`

Grain: `(store_id, ingredient_id)` inventory mutation 1건.

| Column | Type | Null | Validation |
| --- | --- | --- | --- |
| `movement_key` | STRING | no | v1=`event_id` |
| `event_id` | STRING | no | dedup identity |
| `store_id` | STRING | no | inventory stream key |
| `ingredient_id` | STRING | no | inventory stream key |
| `inventory_sequence` | INTEGER | no | positive business mutation order |
| `movement_type` | STRING | no | `CONSUMPTION` / `RECEIPT` |
| `quantity_delta` | DECIMAL | no | consumption<0, receipt>0 |
| `remaining_quantity` | DECIMAL | no | mutation 직후 observation |
| `unit` | STRING | no | ingredient unit |
| `order_id` | STRING | yes | CONSUMPTION required |
| `purchase_order_id` | STRING | yes | RECEIPT required |
| `occurred_at` | TIMESTAMP | no | business time |

동일 stream+sequence를 서로 다른 event_id가 주장하면 `sequence_conflict`다.

### `fact_order`

Grain: Order 1건.

필수: `order_id`, `store_id`, `total_amount`, `item_count`, `occurred_at`, `event_id`, 공통 lineage.

### `fact_order_item`

Grain: Order 안 distinct menu 1건.

필수: `order_item_key`, `event_id`, `order_id`, `store_id`, `menu_id`, `quantity`, `unit_price`, `line_amount`, `occurred_at`, 공통 lineage.

`order_item_key = event_id:menu_id`.

### `fact_purchase_order`

Grain: Purchase Order 1건.

필수: `purchase_order_id`, `store_id`, `supplier_id`, `ingredient_id`, `ordered_quantity`, `unit`, `expected_at`, `purchase_order_sequence`, `status`, `occurred_at`, `event_id`, 공통 lineage.

### `fact_receipt`

Grain: Receipt Event 1건.

필수: `receipt_key`, `event_id`, `purchase_order_id`, `store_id`, `supplier_id`, `ingredient_id`, `received_quantity`, `unit`, `remaining_quantity`, `inventory_sequence`, `purchase_order_sequence`, `occurred_at`, 공통 lineage.

## 5. Reference / Dimension Schema

| Dataset | Business key | 최소 Column |
| --- | --- | --- |
| `dim_area` | `area_id` | `area_id`, `region`, `district`, `commercial_type`, demand index fields |
| `dim_store` | `store_id` | `store_id`, `name`, `area_id`, `store_size`, `seat_count`, `opened_at`, `is_active` |
| `dim_menu` | `menu_id` | `menu_id`, `name`, `category` |
| `dim_ingredient` | `ingredient_id` | `ingredient_id`, `name`, `unit`, `supplier_id` |
| `dim_supplier` | `supplier_id` | `supplier_id`, `name`, `lead_time_hours` |
| `store_menu` | `store_id + menu_id` | `unit_price`, `is_active` |
| `menu_recipe` | `menu_id + ingredient_id` | `required_quantity`, `unit` |
| `store_reorder_policy` | `store_id + ingredient_id` | target/reorder/safety policy metadata |

Lead time의 canonical 단위는 `lead_time_hours`로 통일한다.

## 6. Realtime Serving Primitive Contract

Realtime primitive는 Flink → DynamoDB serving contract다. Silver/Gold의 analytical table을 대체하지 않는다.

### `inventory_realtime_state`

Grain: `store_id + ingredient_id`.

| Column | Type | Null | 의미 |
| --- | --- | --- | --- |
| `store_id` | STRING | no | store |
| `ingredient_id` | STRING | no | ingredient |
| `current_quantity_projection` | DECIMAL | no | settled base + contiguous live delta |
| `unit` | STRING | no | ingredient unit |
| `recent_consumption_rate_1h` | DECIMAL | no | CONSUMPTION만 사용, >=0 |
| `last_receipt_at` | TIMESTAMP | yes | latest receipt business time |
| `last_applied_sequence` | INTEGER | no | contiguous applied frontier |
| `settled_sequence` | INTEGER | no | authoritative cutoff |
| `settled_quantity` | DECIMAL | no | quantity at cutoff |
| `settlement_version` | INTEGER | no | monotonic correction version |
| `provisional_updated_at` | TIMESTAMP | no | projection update time |

### `store_realtime_sales`

Grain: store-as-of.

필수 후보: `store_id`, `recent_order_count_5m`, `today_order_count`, `today_sales_amount`, `provisional_updated_at`.

### `store_menu_realtime_sales`

Grain: `store_id + menu_id + as_of/day`.

필수 후보: `store_id`, `menu_id`, `today_quantity_sold`, `today_order_count`, `today_sales_amount`, `provisional_updated_at`.

## 7. Gold Baseline Schema

Baseline은 느리게 변하는 historical knowledge다.

공통 provenance:

| Column | Type | Null | 의미 |
| --- | --- | --- | --- |
| `baseline_source` | STRING | no | `STORE` / `AREA` / `COHORT` |
| `baseline_sample_days` | INTEGER | no | contributing distinct days |
| `baseline_observation_count` | INTEGER | no | contributing rows/events/windows |
| `baseline_updated_at` | TIMESTAMP | no | batch calculation time |
| `processing_run_id` | STRING | no | batch lineage |

### `store_ingredient_consumption_baseline`

Grain: `store_id + ingredient_id + day_of_week + hour_of_day`.

필수: `store_id`, `ingredient_id`, `day_of_week`, `hour_of_day`, `avg_consumption_rate_per_hour`, optional `p50/p90`, common provenance.

### `area_ingredient_consumption_baseline`

Grain: `area_id + ingredient_id + day_of_week + hour_of_day`.

필수: `area_id`, `ingredient_id`, `day_of_week`, `hour_of_day`, `avg_consumption_rate_per_hour`, common provenance.

### `cohort_ingredient_consumption_baseline`

Grain: `commercial_type + store_size_bucket + seat_count_bucket + ingredient_id + day_of_week + hour_of_day`.

필수: cohort fields, ingredient/time fields, `avg_consumption_rate_per_hour`, common provenance.

Menu sales baseline도 동일한 Store/Area/Cohort grain을 따르며 metric은 `quantity_sold`, `order_count`, `sales_amount`, `sales_rate_per_hour`를 사용한다.

## 8. Hybrid Decision Contract

Hybrid Decision 결과는 Batch 실행 시점에 고정된 Gold row가 아니라, Serving/Decision Layer가 realtime primitive와 resolved baseline/reference를 조합해 계산한다.

### `store_inventory_forecast`

Grain: `store_id + ingredient_id + as_of + forecast_horizon_minutes`.

필수 Column:

* `store_id`
* `ingredient_id`
* `as_of`
* `forecast_horizon_minutes`
* `current_quantity`
* `recent_consumption_rate_per_hour`
* nullable `resolved_baseline_rate_per_hour`
* `baseline_source`: `STORE | AREA | COHORT | REALTIME_ONLY`
* `forecast_consumption_rate_per_hour`
* `expected_consumption`
* `expected_quantity`
* nullable `expected_depletion_at`
* `forecast_method`
* `forecast_model_version`
* `algorithm_version`

MVP baseline blend:

```text
forecast_rate = α * recent_rate + (1-α) * resolved_baseline_rate
```

`REALTIME_ONLY`에서는 baseline이 없으므로 `forecast_rate = recent_rate` fallback을 허용한다.

recent rate와 baseline 모두 충분하지 않으면 depletion/risk를 강제로 숫자로 만들지 않고 `UNKNOWN` 상태를 허용한다.

### `store_stockout_risk`

Grain: `store_id + ingredient_id + as_of + forecast_horizon_minutes`.

필수: forecast lineage, `current_quantity`, `forecast_consumption_rate_per_hour`, nullable `expected_depletion_at`, `lead_time_hours`, `safety_buffer_hours`, `risk_level`, `risk_reason`, `algorithm_version`.

MVP `risk_level`: `CRITICAL | HIGH | NORMAL | UNKNOWN`.

### `store_reorder_recommendation`

Grain: `store_id + ingredient_id + as_of`.

필수: `current_quantity`, nullable `expected_depletion_at`, `lead_time_hours`, `outstanding_incoming_quantity`, `recommended_order_at`, `recommended_quantity`, `stockout_risk`, `reason`, forecast/model lineage.

자동 PO가 아니라 manager approve/modify/reject를 위한 Decision Input이다.

## 9. HQ Analytical Gold

### `hq_store_daily_performance`

Grain: `business_date + store_id`.

최소: order count, sales amount, menu quantity, comparison baseline, change vs baseline.

### `hq_store_risk_summary`

Grain: `store_id + as_of`.

최소: critical/high-risk ingredient count, nearest depletion time, reorder required count, baseline/provenance summary.

### `hq_menu_sales_summary`

Grain: `area/store scope + menu + period`.

최소: quantity, order count, sales amount, baseline, change vs baseline.

## 10. Cold Start Validation

Baseline Resolver는 다음 우선순위를 따른다.

```text
STORE → AREA → COHORT → REALTIME_ONLY
```

Store baseline 사용 여부는 config threshold (`MIN_STORE_HISTORY_DAYS`, `MIN_STORE_OBSERVATIONS`)로 결정한다.

Resolver 결과에는 최소 `baseline_source`, sample metadata, resolved baseline updated time을 남긴다.

## 11. ML 확장성

Silver Fact schema는 ML feature를 직접 포함하지 않는다. Training/Feature Dataset은 Silver/Gold baseline에서 파생한다.

Forecast Provider가 바뀌어도 Section 8 output contract는 유지한다.

최소 lineage:

```text
forecast_method
forecast_model_version
algorithm_version
```

## 12. Validation / Replay

* Bronze는 duplicate/out-of-order raw arrival을 보존한다.
* Silver는 `event_id` 기반 idempotent canonicalization을 보장한다.
* Inventory sequence gap/late/conflict만으로 valid fact를 삭제하지 않는다.
* Baseline batch는 target partition/window 재실행 시 idempotent해야 한다.
* Hybrid Decision 결과는 input state + baseline/model lineage로 재현 가능해야 한다.
* Reconciliation/Settlement correction 이후 realtime projection은 `settled base + post-cutoff live delta`를 유지한다.
