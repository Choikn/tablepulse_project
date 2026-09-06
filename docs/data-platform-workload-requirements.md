# TABLEPULSE Data Platform Workload Requirements

## 1. 목적

이 문서는 각 데이터 처리 영역이 요구하는 Freshness, Write, Query, Replay 특성만 정의한다. 상세 Schema/Algorithm은 `docs/data-processing/01~05`를 따른다.

## 2. 공통 전제

| 항목 | 현재 기준 |
| --- | --- |
| Event Contract | 4 Event: order / consumption / PO / receipt |
| Delivery | at-least-once, potentially out-of-order |
| Event Dedup | `event_id` |
| Inventory Stream | `(store_id, ingredient_id)` + `inventory_sequence` |
| PO Stream | `purchase_order_id` + `purchase_order_sequence` |
| Operational Truth | PostgreSQL |
| Realtime State | Flink → DynamoDB |
| Reconciliation | S3 Bronze + Flink metadata/state → 5분 PASS/FAIL |
| Settlement | Reconciliation mismatch 시 Targeted Bronze correction → Kinesis → Flink |
| Historical Batch | Bronze → Silver + Reference → Gold |
| Cold Start | STORE → AREA → COHORT → REALTIME_ONLY |

## 3. Workload Matrix

| Dataset/State | Grain | Freshness | Update | 주요 사용 |
| --- | --- | --- | --- | --- |
| Bronze Event | arrival 1건 | near-realtime 또는 historical upload | append | replay/audit/reconciliation |
| Silver Facts | atomic business fact | batch | idempotent rebuild | analytics/baseline |
| `inventory_realtime_state` | store+ingredient | seconds/minutes | continuous | current inventory/decision |
| `store_realtime_sales` | store | seconds/minutes | continuous | Store/HQ current |
| `store_menu_realtime_sales` | store+menu | seconds/minutes | continuous | Store/HQ current |
| Reconciliation Result | closed window / stream | 5분 cadence | append | DQ/correctness audit |
| Settlement | store+ingredient | mismatch 발생 시 | event-driven correction | realtime state base correction |
| Store Baseline | store+entity+dow+hour | batch | recompute | decision |
| Area Baseline | area+entity+dow+hour | batch | recompute | cold start |
| Cohort Baseline | cohort+entity+dow+hour | batch | recompute | cold start |
| Forecast/Risk/Recommendation | store+ingredient+as_of | request/current | derived | Store/HQ current |
| Ops History | run/anomaly/reconciliation | near-realtime~batch | append | admin/trace |

## 4. Realtime Inventory Requirements

State에서 유지하는 주요 값:

```text
current_quantity_projection
recent_consumption_quantity_1h
last_receipt_at
last_applied_sequence
settled_sequence
settled_quantity
settlement_version
provisional_updated_at
```

요구사항:

- `(store_id, ingredient_id)` point lookup
- `event_id` duplicate 방지
- business sequence 기반 contiguous apply
- sequence gap / late / conflict 관측
- 최근 1시간 consumption quantity 유지
- Settlement 적용 후 post-settlement live delta 재계산
- checkpoint/savepoint recovery
- DynamoDB state 재구축 가능

`recent_consumption_quantity_1h`는 최근 한 시간의 **수량 합계**다. Forecast 단계에서 필요하면 `quantity / time` 형태의 rate로 변환한다.

## 5. Realtime Sales Requirements

Store state:

```text
recent_order_count_5m
today_order_count
today_sales_amount
```

Store/Menu state:

```text
today_quantity_sold
today_order_count
today_sales_amount
```

요구사항:

- event-time 기준 recent window
- business day rollover
- late Event 처리
- store/store+menu point lookup

## 6. Reconciliation / Settlement Requirements

5분 Reconciliation은 Silver/Gold를 만드는 Batch도, PostgreSQL inventory checkpoint를 주기적으로 발행하는 작업도 아니다.

```text
S3 Bronze
+
Flink processing/state metadata
        ↓
closed window / processing accounting / sequence continuity 검사
        ↓
     PASS / FAIL
             │
             └─ FAIL
                  ↓
          Targeted Bronze query
                  ↓
       safe settled_sequence
       correct settled_quantity
                  ↓
         Settlement Kinesis
                  ↓
               Flink
```

Reconciliation 요구사항:

- 같은 closed ingest window의 Bronze/Flink 수신량 비교
- Flink processing accounting 검증
- sequence scope별 `last_contiguous_sequence` / unresolved gap 확인
- PASS/FAIL 및 anomaly history 기록
- PASS 자체는 Settlement Event 발생을 의미하지 않음

Settlement 요구사항:

- mismatch 범위에 대해서만 targeted correction
- 동일 Inventory Stream에 대해 monotonic settlement 처리
- same settlement replay idempotency
- older settlement 무시
- `sequence <= settled_sequence` Live Delta 제거 가능
- `sequence > settled_sequence` Live Delta 유지
- Projection 재계산
- Reconciliation run / settlement history traceability

## 7. Silver Requirements

Silver는 Event를 Canonical Business Fact로 변환한다.

요구사항:

- Bronze → deterministic transform
- `event_id` idempotency
- `order_created.items[]` fan-out
- receipt dual mapping
- Decimal precision 보존
- inventory movement signed delta
- lineage 유지
- period/run 단위 rebuild

자세한 mapping은 `data-processing/02-bronze-to-silver.md`를 따른다.

## 8. Reference / Gold Requirements

Gold는 Historical Context다.

Periodic production flow는 기존 하나의 EventBridge Scheduler에서 시작한다.

```text
Scheduler (Asia/Seoul 15:00, 22:00)
→ STANDARD Step Functions
→ SilverETL success
→ PeriodicGold
→ gold/current.json
```

두 workload는 독립 cron의 시차가 아니라 workflow dependency로 연결한다.
Silver 또는 Gold가 실패하면 workflow가 실패하며, Gold validation 전에는
Current pointer를 변경하지 않는다.

```text
PostgreSQL Master
→ S3 Reference Snapshot

Silver Facts
+ Reference Snapshot
→ Store / Area / Cohort Baseline
```

Gold Batch가 운영 PostgreSQL을 매번 직접 대량 JOIN하지 않는다.

요구사항:

- Historical scan/aggregate
- day_of_week/hour_of_day grain
- sample day/count metadata
- batch rerun idempotency
- Store/Area/Cohort candidate lookup

MVP Historical 기간에는 Master가 변하지 않는다고 가정한다. 향후 Master history가 필요하면 versioned reference를 추가한다.

## 9. Decision Requirements

Decision Service는 Batch 완료를 기다리지 않고 최신 Realtime State를 반영한다.

```text
Realtime State
+ Gold Baseline
+ PostgreSQL Current Data
→ Forecast / Risk / Recommendation
```

PostgreSQL Current는 Reconciliation source가 아니라 현재 Supplier/Lead Time/Reorder Policy/Outstanding PO/Recipe 등 Decision에 필요한 Operational Data다.

요구사항:

- STORE → AREA → COHORT → REALTIME_ONLY baseline resolution
- realtime/baseline 모두 부족하면 UNKNOWN/INSUFFICIENT 상태 허용
- current PO incoming quantity 고려
- supplier lead time / safety policy 고려
- Ingredient Risk → Current Recipe → affected menus
- Store current와 HQ current 모두 지원

## 10. Replay / Recovery

| 대상 | Source | 기본 방식 |
| --- | --- | --- |
| Silver | Bronze | run/period rebuild |
| Gold | Silver + Reference | target recompute |
| Realtime State | Flink checkpoint + Targeted Settlement + Event replay | recover/correct |
| Decision | current inputs + lineage | recompute |
| Ops | runtime/batch metadata | 재생성 또는 감사 이력 조회 |

Recovery 우선순위:

```text
Checkpoint Recovery
→ Targeted Settlement
→ Targeted Reprocess
→ Full Bronze Replay/Rebuild
```

## 11. Observability

최소 관측 대상:

```text
ingestion / processing count
lag / freshness
duplicate / reject
sequence gap / stale / conflict
checkpoint status
reconciliation run / PASS / FAIL
settlement version / age
batch run
replay success/failure
```

## 12. 아직 Config로 남길 값

다음은 문서에서 상수로 고정하지 않는다.

- Production store/event 규모
- exact SLA
- retention
- late-event 허용 범위
- `MIN_STORE_HISTORY_DAYS`
- `MIN_STORE_OBSERVATIONS`
- baseline blend alpha
- safety buffer
- cohort bucket 경계
- Forecast horizon
