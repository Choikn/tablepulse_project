# TABLEPULSE Data Platform Dataset Workload Requirements

## 1. 목적과 범위

이 문서는 Logical Model의 Bronze / Silver / Realtime Serving / Gold Baseline / Hybrid Decision / Operations dataset이 요구하는 Freshness, Write/Update, Query, Replay 특성을 정의한다.

PostgreSQL은 계속 Operational Current Truth다.

Linear/GitHub Issue는 구현 목표와 acceptance criteria를 추적하고, workload 자체의 기술 계약은 이 문서가 Source of Truth다.

상태 표기:

* **CONFIRMED** — 현재 설계로 확정
* **MEASURED** — 실행 결과
* **DERIVED** — 측정값에서 계산
* **PROPOSED** — MVP 목표
* **UNKNOWN** — 운영 환경 미정

## 2. Assumption / Evidence

| 항목 | 상태 | 의미 |
| --- | --- | --- |
| Event Contract | CONFIRMED | 4 Event: order, consumption, PO creation, receipt |
| Delivery | CONFIRMED | at-least-once, potentially out-of-order |
| Bronze | CONFIRMED | duplicate/out-of-order 보존, official replay source |
| Silver Dedup | CONFIRMED | `event_id` |
| Inventory Ordering | CONFIRMED | `(store_id, ingredient_id)` + `inventory_sequence` |
| PO Ordering | CONFIRMED | `purchase_order_id` + `purchase_order_sequence` |
| Realtime Primitive | CONFIRMED | Flink가 current/recent primitive 유지 |
| Hybrid Decision | CONFIRMED | Realtime + Gold baseline + Operational reference 조합 |
| Cold Start | CONFIRMED | STORE → AREA → COHORT → REALTIME_ONLY |
| Batch cadence | CONFIRMED | 하루 1~2회 정식 Silver/Gold/settlement |
| Production SLA | UNKNOWN | 실제 매장 수/traffic/concurrency 미정 |

## 3. Dataset Requirement Matrix

| Dataset | Layer | Grain | Freshness | Update | Replay | Serving |
| --- | --- | --- | --- | --- | --- | --- |
| `bronze_event` | Bronze | arrival 1건 | near-realtime | append only | official source | internal |
| Silver Facts | Silver | atomic business fact | batch ≤1 day; MVP run 1~2/day | idempotent append/merge | Bronze rebuild | analytical |
| `inventory_realtime_state` | Realtime | store+ingredient | seconds/minutes | continuous update | Kinesis/Bronze + settlement rebuild | interactive |
| `store_realtime_sales` | Realtime | store-as-of | seconds/minutes | continuous update | recomputable | interactive |
| `store_menu_realtime_sales` | Realtime | store+menu+day/as-of | seconds/minutes | continuous update | recomputable | interactive |
| Store Baseline | Gold | store+entity+dow+hour | 1~2/day | partition recompute | Silver rebuild | Decision input |
| Area Baseline | Gold | area+entity+dow+hour | 1~2/day | partition recompute | Silver rebuild | Cold-start input |
| Cohort Baseline | Gold | cohort+entity+dow+hour | 1~2/day | partition recompute | Silver rebuild | Cold-start input |
| Hybrid Forecast | Decision | store+ingredient+as-of+horizon | request/realtime state freshness | derived on current inputs | reproducible by lineage | interactive |
| Stockout Risk | Decision | store+ingredient+as-of+horizon | request/realtime state freshness | derived on current inputs | reproducible by lineage | interactive |
| Reorder Recommendation | Decision | store+ingredient+as-of | request/realtime state freshness | derived on current inputs | reproducible by lineage | interactive |
| HQ Analytical Gold | Gold | store/area/menu period | batch | partition recompute | Silver rebuild | analytical/UI later |
| Ops datasets | Operations | anomaly/run/reconciliation/settlement | near-realtime~batch | append + status | reproducible detection | admin |

## 4. Realtime Workload

Realtime Path 목적은 `지금` 변하는 primitive를 빠르게 반영하는 것이다.

### Inventory

```text
current_quantity_projection
recent_consumption_rate_1h
last_receipt_at
last_applied_sequence
settlement metadata
```

요구:

* store+ingredient key lookup
* sequence-aware contiguous apply
* event_id dedup
* correction/settlement 적용
* checkpoint recovery
* recent 1h consumption window 유지

`inventory_received`는 quantity/receipt time에는 반영하지만 consumption rate에는 포함하지 않는다.

### Sales

```text
recent_order_count_5m
today_order_count
today_sales_amount
today_menu_sales
```

요구:

* event-time 기준 recent 5m / today aggregation
* late event policy
* store/menu grain point lookup

Realtime output 자체가 Forecast/Risk/Recommendation 전체를 소유하지 않는다.

## 5. Silver Workload

Silver는 Historical/Realtime Event를 Canonical Business Fact History로 통합한다.

핵심 요구:

* Bronze → canonical transform
* `event_id` idempotency
* deterministic row key
* sequence anomaly 보존
* long historical scan
* target partition/window rebuild
* reference snapshot/version 추적

`fact_inventory_movement`는 actual ingredient consumption과 receipt mutation의 authoritative analytical history이며 baseline/forecast의 핵심 입력이다.

## 6. Gold Baseline Workload

Gold Baseline은 사용자에게 오래된 Risk를 직접 보여주기 위한 dataset이 아니다. 현재 Decision 계산에 필요한 historical context를 제공한다.

### Store baseline

장기간 `fact_order_item`, `fact_inventory_movement`를 store/entity/day-of-week/hour 기준으로 집계한다.

### Area baseline

`dim_store.area_id`를 사용해 area/entity/day-of-week/hour 기준으로 집계한다.

### Cohort baseline

MVP cohort key:

```text
commercial_type
store_size_bucket
seat_count_bucket
```

요구:

* batch scan/aggregate
* sample day/count 계산
* baseline provenance 기록
* 동일 partition 재실행 idempotency
* reference snapshot/version 기록

## 7. Cold Start Workload

정확한 fallback/threshold contract는 `data-product-serving-contract.md`가 Source of Truth다. 이 문서는 workload 관점에서 baseline 후보와 quality metadata가 조회 가능해야 한다는 요구를 정의한다.

요구:

```text
STORE / AREA / COHORT baseline candidate lookup
baseline_sample_days
baseline_observation_count
baseline_updated_at
```

개장 직후 recent signal이 부족해도 Area/Cohort historical context를 사용할 수 있어야 한다.

## 8. Hybrid Decision Workload

Forecast/Risk/Recommendation은 Batch 완료를 기다리지 않고 현재 realtime primitive를 반영해야 한다.

```text
Flink Primitive
+ Resolved Gold Baseline
+ Operational Reference / Current State
        ↓
Decision Service
```

Decision 계산 공식/상태값은 `data-product-serving-contract.md`를 따른다.

Risk freshness는 latest realtime primitive freshness를 따라야 하며, Recommendation은 current quantity, forecast demand, supplier lead time, policy, outstanding incoming quantity를 조합할 수 있어야 한다.

Recommendation은 자동 PO가 아니다.

## 9. HQ Analytical Workload

HQ는 여러 Store 결과와 historical facts를 상위 grain에서 조회한다.

최소 후보:

* `hq_store_daily_performance`
* `hq_store_risk_summary`
* `hq_menu_sales_summary`

MVP UI 구현 우선순위는 낮지만 batch contract에는 포함한다.

주요 query:

* store ranking/comparison
* area comparison
* baseline 대비 판매 변화
* risk concentration
* forecast-vs-actual

## 10. ML-ready Requirements

현재 MVP는 ML이 필수가 아니다. 다만 Forecast Provider 교체를 막지 않아야 한다.

Silver에서 재구성 가능한 feature/target 예:

```text
recent_consumption_1h
recent_consumption_3h
same_weekday_hour_baseline
area/cohort baseline
hour_of_day
day_of_week
commercial_type
store_size
seat_count

TARGET: consumption_next_2h
```

Forecast result는 최소 다음 lineage를 저장한다.

```text
forecast_method
forecast_model_version
algorithm_version
```

## 11. Observability / Data Quality Workload

Business Data와 Operations Data를 분리한다.

관측 최소 항목:

```text
ingestion count/rate
processing count/rate
ingestion latency
processing latency
end-to-end latency
bronze freshness
silver/baseline freshness
duplicate
reject
sequence gap/out-of-order/stale/conflict
reconciliation status
settlement history
batch processing run
replay success/failure
```

Cold Start/Forecast도 traceability를 위해 baseline/model/input freshness lineage를 추적할 수 있어야 한다.

## 12. Replay / Recovery Requirements

| 대상 | Source | 방식 |
| --- | --- | --- |
| Silver | Bronze | full/period rebuild |
| Gold Baseline | Silver | target partition/window rebuild |
| Realtime State | checkpoint + settlement | recover/correct |
| Hybrid Decision | realtime input + baseline/reference/model lineage | recompute |
| HQ Gold | Silver/Gold baseline | period rebuild |
| Ops anomaly | Bronze/Silver/runtime metadata | detection rerun 가능 |

Recovery priority:

```text
Checkpoint Recovery
→ Targeted Settlement
→ Partition/Window Reprocess
→ Full Replay/Rebuild
```

## 13. 공통 Processing Requirements

- **R1:** Raw Event/Reject 장기 보존.
- **R2:** Silver `event_id` idempotency.
- **R3:** business sequence continuity 검증.
- **R4:** event-time aggregation과 late event 처리.
- **R5:** Bronze→Silver→Gold rebuild.
- **R6:** Flink realtime primitive와 Batch baseline 책임 분리.
- **R7:** Hybrid Decision이 최신 realtime state를 반영.
- **R8:** Cold Start fallback 지원.
- **R9:** baseline provenance/sample quality 기록.
- **R10:** HQ aggregate 확장 가능.
- **R11:** Forecast Provider/model lineage 분리.
- **R12:** Freshness/Latency/DQ/Recovery observability.

## 14. Open Questions

다음은 운영/실험으로 조정한다.

* Production stores/orders/events 규모
* 정확한 SLA
* retention
* late-event 허용 범위
* `MIN_STORE_HISTORY_DAYS`
* `MIN_STORE_OBSERVATIONS`
* baseline blend `alpha`
* safety buffer
* store_size/seat_count bucket 경계
* Forecast horizon

이 값들은 Contract 구조가 아니라 config/policy다.
