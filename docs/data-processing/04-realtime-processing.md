# Kinesis → Flink → DynamoDB Realtime Processing

## 1. 처리 흐름

Realtime Processing은 Live Event를 빠르게 Current Projection으로 반영하고, 5분 Reconciliation은 S3 Bronze와 Flink 처리 상태를 같은 closed window / sequence 기준으로 비교해 정합성을 검사한다.

```text
Backend → Realtime Event Kinesis ──────────────┐
                  │                             │
                  ├─→ Firehose → S3 Bronze ───┐│
                  │                            ││
                  └─→ Flink → DynamoDB ───────┼┘
                                               │
                                      every 5 minutes
                                               ▼
                                         Reconciliation
                                               │
                                      PASS ─────┴───── FAIL
                                                       │
                                                       ▼
                                               Targeted Bronze Batch
                                                       │
                                                       ▼
                                              Settlement Kinesis
                                                       │
                                                       ▼
                                                     Flink
                                                       │
                                                       ▼
                                               DynamoDB correction
```

DynamoDB는 Event History가 아니라 현재 Read Model이다. Event History와 replay/recovery source는 Bronze가 담당한다.

5분 Reconciliation은 PostgreSQL inventory를 읽어 정기 checkpoint를 만드는 작업이 아니다. PostgreSQL은 Backend Operational DB와 Current Decision 입력으로 유지되지만 Streaming Reconciliation source로 사용하지 않는다.

Reconciliation Job은 DynamoDB를 직접 수정하지 않는다. mismatch가 확인되면 Bronze를 targeted recalculation하여 Settlement Event를 발행하고 Flink가 같은 keyed state에 적용한다. 따라서 `inventory_realtime_state`의 writer는 Flink 하나로 유지한다.

Periodic Gold도 inventory current row를 직접 쓰지 않는다. Gold/Silver의
`fact_inventory_movement`에서 safe contiguous cutoff `N`과 해당 이벤트의
authoritative `remaining_quantity` `Q(N)`을 계산한 뒤, 동일한 Settlement Kinesis
계약으로 `inventory_settlement`을 발행한다. Flink가 이를 적용한 후
`current_quantity_projection = Q(N) + Σ(delta(sequence > N))`을 계산하며,
Dashboard와 Decision API는 이 DynamoDB projection만 읽는다.

## 2. `inventory_realtime_state`

Grain:

```text
store_id + ingredient_id
```

관리 값:

```text
store_id
ingredient_id
current_quantity_projection
unit
recent_consumption_quantity_1h
last_receipt_at
last_applied_sequence
settled_sequence
settled_quantity
settlement_version
provisional_updated_at
```

DynamoDB Item 예시:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "current_quantity_projection": "8420",
  "unit": "g",
  "recent_consumption_quantity_1h": "1200",
  "last_receipt_at": "2026-09-03T07:32:15+09:00",
  "last_applied_sequence": 1287,
  "settled_sequence": 1250,
  "settled_quantity": "9100",
  "settlement_version": 17,
  "provisional_updated_at": "2026-09-03T10:20:00+09:00"
}
```

`recent_consumption_quantity_1h`는 최근 1시간의 소비량 합이다. persisted field를 `rate`라는 이름으로 저장하지 않는다.

## 3. Live Inventory Event 처리

사용 Event:

```text
inventory_consumed
inventory_received
```

소비:

```text
quantity_delta = -consumed_quantity
```

입고:

```text
quantity_delta = +received_quantity
```

현재 Settlement 이후 연속적으로 들어온 Delta를 적용해 Projection을 만든다.

```text
current_quantity_projection
= latest settled_quantity
+ SUM(valid contiguous live delta where sequence > settled_sequence)
```

예를 들어:

```text
settled_sequence = 1250
settled_quantity = 9100g
1251 = -200g
1252 = -100g
```

이면:

```text
current_quantity_projection = 8800g
last_applied_sequence = 1252
```

이다.

## 4. 최근 1시간 소비량

`recent_consumption_quantity_1h`는 최근 1시간의 `inventory_consumed.consumed_quantity` 합이다.

```text
inventory_consumed
       ↓
keyBy(store_id, ingredient_id)
       ↓
Flink Window / Keyed State
       ↓
recent_consumption_quantity_1h
```

Sliding Window 또는 일정 시간 Bucket 방식으로 유지할 수 있다. 구현 선택은 달라도 persisted 의미는 최근 1시간 소비 수량 합계로 고정한다.

## 5. 마지막 입고 시각

`inventory_received`가 들어오면:

```text
last_receipt_at = inventory_received.occurred_at
```

으로 갱신한다. 늦게 도착한 과거 Event가 현재보다 오래된 `occurred_at`을 갖는 경우 arrival 순서만으로 최신값을 덮어쓰지 않는다.

## 6. Inventory Sequence

Sequence scope:

```text
store_id + ingredient_id
```

`last_applied_sequence`는 현재 Projection에 연속적으로 반영된 마지막 sequence다.

```text
last_applied_sequence = 1287
incoming sequence = 1288
→ 정상 적용
```

```text
last_applied_sequence = 1287
incoming sequence = 1290
→ 1288~1289 gap 존재
```

Gap이 있는 상태에서 1290을 contiguous frontier로 만들지 않는다. pending future sequence / unresolved gap 상태를 유지하고 누락 sequence가 도착하거나 recovery 정책이 실행된 후 frontier를 전진한다.

## 7. 5분 Reconciliation

5분은 sequence의 소유 범위가 아니라 정합성을 검증하는 주기다.

```text
EventBridge Scheduler (5분)
        ↓
closed ingest window + grace 선택
        ↓
S3 Bronze → Athena 집계
        +
Flink processing/state metadata
        ↓
Transport / Processing / Sequence 검증
        ↓
     PASS / FAIL
```

### 검사 대상 window 선택

- Window = `floor(ingested_at, 5분)` (UTC). `occurred_at` 이 아니다.
- Detect Lambda는 `floor(now_utc - lag, 5분)` 한 개 window를 검사한다. `lag` 는
  Flink RECON 행이 확정되기까지의 지연을 흡수한다: Flink는 window 첫 이벤트 시각 +
  `WINDOW_MS + _GRACE_MS`(=10분) processing-time 타이머 후에 행을 쓰므로 최악 ~T+15분.
  기본 `lag = 20분`.
- Window / `ingested_at` 은 **UTC**, S3 Bronze 시간 파티션(`year/month/day/hour`)은
  Firehose `custom_time_zone="Asia/Seoul"` 때문에 **KST wall-clock**이다. Detect는
  UTC window를 KST(+9)로 변환해 `year/month/day/hour` 파티션을 prune한 뒤, 그 안에서
  UTC `ingested_at` 으로 다시 `[w, w+5분)` 필터한다.
- 그 window의 Flink RECON 행이 아직 없으면 판정은 **INCONCLUSIVE** — correction 없이
  기록만 하고 다음 tick에서 같은 window를 재시도한다.

Reconciliation은 최소 다음을 확인한다.

### Transport completeness

같은 closed ingest window에서:

```text
Bronze raw_record_count == Flink raw_source_count
```

`raw_source_count` = Flink 오퍼레이터가 받은 원천 레코드 수(분류 실패분 포함). Bronze
count는 완전히 다른 경로(Firehose → S3 → Athena)에서 독립적으로 세므로 이 대조가
레코드 유실을 잡는 주 신호다.

### Flink processing accounting

```text
raw_source_count == accounted_count
accounted_count
= parse_reject_count
+ contract_reject_count
+ duplicate_count
+ accepted_count
```

현재 그래프에서 `ReconProcess` 는 parse/dedup 뒤에 있어 두 값이 같지만(회귀 가드),
미래에 레코드를 흘리는 경로가 추가되면 즉시 드러난다.

### Sequence continuity

Inventory stream별로 최소 다음 상태를 본다.

```text
max_seen_sequence
last_contiguous_sequence
unresolved_gap_count
```

`unresolved_gap_count > 0` 이면 FAIL, `safe_cutoff_hint = last_contiguous_sequence`.
`settled_sequence`는 단순 `max_seen_sequence`가 아니라 검증된 safe contiguous cutoff
(`last_contiguous_sequence`)까지만 전진한다.

PASS이면 `ops/reconciliation_result/` 에 감사 결과만 기록하고 correction은 발생시키지
않는다. FAIL이면 영향받은 `store_id + ingredient_id` 마다 `ops/data_quality_anomaly/`
를 기록하고 Step Functions(Targeted Settlement)를 시작한다. Reconciliation source는
**S3 Bronze + Athena + Flink DynamoDB 메타데이터뿐이다 — PostgreSQL 을 읽지 않는다**.

## 8. FAIL → Targeted Settlement

```text
FAIL
 ↓
영향 store / ingredient 식별 (ComputeCorrection Lambda)
 ↓
DynamoDB inventory item에서 현재 settled_sequence / settlement_version 조회
 ↓
Athena targeted Bronze query (inventory_sequence > 현재 settled_sequence, KST day prune)
 ↓
safe contiguous cutoff 계산 (첫 gap 직전까지)
 ↓
settled_quantity = cutoff sequence 이벤트의 data.remaining_quantity
 ↓
Settlement Event (settlement_version = 현재 + 1)  → Settlement Kinesis
 ↓
Flink Base Correction → DynamoDB serving projection 보정
 ↓
Wait → ReVerify Lambda: DynamoDB 재조회로 settled_sequence/version 반영 확인
```

- `settled_quantity` 는 0부터 delta를 replay하지 않는다. `inventory_consumed` /
  `inventory_received` 이벤트가 backend 재고 스냅샷 `data.remaining_quantity` 를 담으므로
  contiguous cutoff sequence를 가진 이벤트의 그 값을 그대로 base로 쓴다.
- contiguous cutoff를 전진시킬 수 없으면(첫 기대 sequence부터 없음, 또는 같은 sequence
  중복 이벤트가 `remaining_quantity` 불일치) settlement를 발행하지 않고
  `ops/data_quality_anomaly/` 에 `escalate=true` 로 기록한다.
- ReVerify가 미해결이면 `ops/data_quality_anomaly/` 에 `SETTLEMENT_NOT_APPLIED` 를
  `escalate=true` 로 기록하고 state machine을 Fail로 종료한다(실제 알림/에스컬레이션은 별도).

Settlement는 매 5분마다 무조건 생성되는 checkpoint가 아니다. Reconciliation에서 mismatch가 확인되어 correction이 필요한 경우에 생성한다.

## 9. Settlement Event

현재 Settlement 메시지 의미:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "settled_sequence": 1300,
  "settled_quantity": "9200",
  "settlement_version": 18,
  "settled_at": "2026-09-03T10:25:00+09:00",
  "reconciliation_run_id": "recon-20260903-1025"
}
```

| 필드 | 의미 |
| --- | --- |
| `store_id` | Store |
| `ingredient_id` | Ingredient |
| `settled_sequence` | Bronze에서 검증/재계산한 safe contiguous inventory cutoff |
| `settled_quantity` | 해당 cutoff 직후 Bronze Event를 재계산한 correction base |
| `settlement_version` | Settlement 갱신/교정 순서 |
| `settled_at` | 기준점을 확정한 시각 |
| `reconciliation_run_id` | 해당 Reconciliation/Targeted Batch lineage |

이 필드들은 유지한다. 이번 설계 복구에서 새로운 Settlement field를 추가하지 않는다.

## 10. Settlement를 Flink State에 적용하는 방법

현재 Flink State가:

```text
settled_sequence = 1250
settled_quantity = 9100
settlement_version = 17
last_applied_sequence = 1320
```

이고 새 Settlement가:

```text
settled_sequence = 1300
settled_quantity = 9200
settlement_version = 18
```

이면 `current_quantity_projection = 9200`으로 단순 overwrite하지 않는다.

```text
sequence <= 1300
→ 새 Settlement base에 이미 포함됨
→ correction 재계산 state에서 제거 가능

sequence > 1300
→ live tail로 유지
```

예:

```text
1301 = -200
1302 = -100
1310 = +100
1320 = -300
합계 = -500
```

그러면:

```text
current_quantity_projection
= 9200 + (-500)
= 8700
```

이다.

핵심식:

```text
current_quantity_projection
=
latest settled_quantity
+
all valid contiguous live deltas after settled_sequence
```

## 11. Flink 내부 State

DynamoDB에 노출하는 Read Model보다 Flink 내부에는 Settlement 이후 Delta를 재계산할 수 있는 bounded state가 필요하다.

개념적으로 최소 다음을 유지한다.

```text
settled_sequence
settled_quantity
settlement_version
last_applied_sequence
post-settlement live delta / correction buckets
sequence gap state
recent consumption window state
last_receipt_at
```

실제 serialization이나 bucket physical shape는 구현 세부사항이며 이 문서에서 새 schema로 고정하지 않는다.

## 12. Settlement 처리 규칙

### 오래된 Settlement

Cutoff sequence가 최신성의 1차 기준이고, version은 같은 cutoff의 correction
revision에만 비교한다.

```text
incoming settled_sequence < current settled_sequence
→ ignore
incoming settled_sequence > current settled_sequence
→ apply (version 값과 무관)
incoming settled_sequence == current settled_sequence
  and incoming settlement_version <= current settlement_version
→ ignore
```

### 같은 Settlement 재전송

동일 Settlement가 다시 들어와도 결과가 바뀌지 않도록 idempotent하게 처리한다.

### 같은 sequence에 대한 correction

`settlement_version`은 `settled_sequence`와 별개다. 같은 cutoff의 계산 결과를 다시 교정할 수 있다.

```text
settled_sequence = 1300
settled_quantity = 9200
settlement_version = 18

→ correction

settled_sequence = 1300
settled_quantity = 9250
settlement_version = 19
```

### 늦게 도착한 pre-settlement Event

Settlement 1300이 적용된 뒤 sequence 1298이 도착하면 Projection에 다시 더하지 않는다.

```text
incoming inventory_sequence <= settled_sequence
→ current projection delta로 재적용하지 않음
```

Audit/conflict 판단에는 사용할 수 있다.

## 13. 두 Kinesis Stream의 Ordering

```text
Realtime Event Kinesis
Settlement Kinesis
```

두 Stream 사이에는 전역 ordering이 없다. 정합성은 transport arrival order가 아니라:

```text
inventory_sequence
settled_sequence
settlement_version
```

으로 판단한다.

Settlement Stream도 논리적으로 `store_id + ingredient_id`를 partition key로 사용하고, Flink에서는 Realtime Inventory Stream과 Settlement Stream을 같은 key로 연결한다.

## 14. Realtime Sales State

`store_realtime_sales` grain:

```text
store_id
```

대표 값:

```text
recent_order_count_5m
today_order_count
today_sales_amount
provisional_updated_at
```

`store_menu_realtime_sales` grain:

```text
store_id + menu_id
```

대표 값:

```text
today_quantity_sold
today_order_count
today_sales_amount
provisional_updated_at
```

입력은 `order_created` 및 `order_created.items[]`다.

## 15. 장애와 복구

기본 복구 우선순위:

```text
Flink Checkpoint Recovery
→ Targeted Settlement
→ Targeted Reprocess
→ Full Bronze Replay / Rebuild
```

Flink 장애 후 checkpoint/savepoint에서 keyed state를 복구하고 Kinesis를 replay한다. 복구 후에도 old/same settlement, already-applied live event, late pre-settlement event가 Projection을 중복 변경하면 안 된다.

Bronze는 replay/recovery의 durable source이며 DynamoDB는 재구축 가능한 Realtime Projection이다.

## 16. PostgreSQL / Gold / Decision과의 경계

세 경로를 혼동하지 않는다.

```text
5분 Reconciliation
= S3 Bronze + Flink metadata/state
= PostgreSQL 사용 안 함

Silver → Gold
= Silver Facts + S3 Reference Snapshot
= 운영 PostgreSQL 직접 JOIN 안 함

Current Decision
= DynamoDB Realtime State + Gold Baseline + PostgreSQL Current Data
```

PostgreSQL은 Backend Operational DB와 현재 Decision에 필요한 Supplier/Lead Time/Reorder Policy/Outstanding PO/Recipe 등의 Current Data 역할을 유지한다.

## 17. 최종 원칙

```text
Bronze
= Reconciliation / Replay / Targeted Recovery source

Flink
= Live Event 처리 + correctness state + Settlement 적용

Reconciliation
= 5분마다 Bronze와 Flink의 closed window / sequence correctness 검사

Settlement
= mismatch가 확인됐을 때만 발생하는 targeted correction input

DynamoDB
= Flink가 쓰는 재생성 가능한 Current Read Model
```

Forecast, Stockout Risk, Reorder Recommendation은 Flink가 아니라 Decision Service에서 계산한다.

## 18. Stateful deployment contract (TRE-48)

Flink의 keyed state는 `flink/stateful_topology.json`에 기록된 logical name,
operator identity, `key_by`, state descriptor 이름을 계약으로 사용한다. 해당 값의
변경·삭제·불명확한 추가는 자동 배포하지 않고 state migration 검토 대상으로
분류한다. CD는 이 계약 검증을 bundle 업로드와 Terraform apply보다 먼저
실행한다.

현재 운영 snapshot은 TRE-25~TRE-34 시절의 자동 생성 operator identity를
사용한다. TRE-48 전용 Python 3.11/PyFlink 1.20.5 MiniCluster의 Legacy→Legacy
restore와 Managed Flink state-preserving restore를 검증했으며, 그 결과는
`flink/stateful_topology_baseline.json`에 기록한다. explicit UID 전환은 실제
production savepoint와의 별도 migration 증거 없이는 적용하지 않는다.
descriptor/key 변경은 여전히 state migration 대상으로 분류한다. 검증되지
않은 legacy migration 또는 state reset이 필요한 경우에는 TRE-29/TRE-30
recovery 절차와 명시적인 safe sequence cutoff가 선행되어야 한다.
`SKIP_RESTORE_FROM_SNAPSHOT` 또는 state 삭제를 CD에서 자동 선택하지 않는다.

복구 handoff의 최소 계약은 다음과 같다.

```text
Flink internal state loss
→ surviving DynamoDB projection 확인
→ Bronze를 authoritative replay source로 사용
→ safe sequence cutoff 고정
→ duplicate protection / settlement / reconciliation PASS
→ 그 후에만 serving state 재생성
```
