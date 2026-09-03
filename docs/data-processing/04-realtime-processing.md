# Kinesis → Flink → DynamoDB Realtime Processing

## 1. 처리 흐름

Realtime Processing은 Live Event와 5분 Reconciliation 결과를 함께 처리해 현재 매장 상태를 유지한다.

```text
Backend → Realtime Event Kinesis ──────────────┐
                                               │
PostgreSQL Inventory                           │
        │                                      │
        └─ every 5 minutes → Reconciliation    │
                              │                │
                              ▼                │
                       Settlement Kinesis ─────┤
                                               ▼
                                             Flink
                                               │
                           keyBy(store_id, ingredient_id)
                                               │
                    ┌──────────────────────────┼──────────────────────────┐
                    │                          │                          │
          inventory_realtime_state   store_realtime_sales   store_menu_realtime_sales
                    │                          │                          │
                    └──────────────────────────┴──────────────────────────┘
                                               │
                                               ▼
                                            DynamoDB
```

DynamoDB는 Event History가 아니라 현재 Read Model이다. Event History는 Bronze가 담당한다.

Reconciliation Job은 DynamoDB를 직접 수정하지 않는다. Settlement Event를 발행하고 Flink가 Live Event와 Settlement Event를 같은 keyed state에서 처리한다. 따라서 `inventory_realtime_state`의 writer는 Flink 하나로 유지한다.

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

`recent_consumption_quantity_1h`는 최근 1시간의 소비량 합이다. `rate`라는 이름으로 저장하지 않는다.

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
= settled_quantity
+ SUM(valid live delta where sequence > settled_sequence)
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

Flink가 매번 Kinesis의 지난 한 시간을 다시 읽는 구조가 아니다.

```text
inventory_consumed
       │
       ▼
keyBy(store_id, ingredient_id)
       │
       ▼
Flink Window / Keyed State
       │
       ▼
recent_consumption_quantity_1h
```

구현은 Sliding Window 또는 일정 시간 Bucket을 유지하는 방식으로 할 수 있다. 예를 들어 5분 Bucket 12개를 유지하면 최근 1시간 합계를 계산할 수 있다.

예시:

```text
09:35 250g
09:50 400g
10:05 200g
10:15 350g

10:20 기준 recent_consumption_quantity_1h = 1200g
```

## 5. 마지막 입고 시각

`inventory_received`가 들어오면:

```text
last_receipt_at = inventory_received.occurred_at
```

으로 갱신한다.

늦게 도착한 과거 Event가 현재보다 오래된 `occurred_at`을 갖는 경우 단순 arrival 순서로 최신값을 덮어쓰지 않는다.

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

Gap이 있는 상태에서 1290을 바로 contiguous frontier로 만들지 않는다. 필요하면 pending state에 보관하고 누락 sequence가 도착하거나 recovery 정책이 실행된 후 전진한다.

## 7. 5분 Reconciliation

5분마다 PostgreSQL의 Operational Truth를 기준으로 Realtime Projection의 기준점을 갱신한다.

```text
EventBridge Schedule
      │ every 5 minutes
      ▼
Reconciliation Job
      │
      ▼
PostgreSQL inventory read
      │
      ▼
Settlement records 생성
      │
      ▼
Settlement Kinesis
      │
      ▼
Flink
```

현재 Event 설계에서 PostgreSQL inventory mutation version이 `inventory_sequence`로 이어진다는 전제에서, PostgreSQL이 다음 상태라면:

```text
store_id = store_001
ingredient_id = ingredient_beef
quantity = 9200
inventory version = 1300
```

Reconciliation 결과는:

```text
sequence 1300까지 authoritative quantity = 9200
```

이라는 의미를 가진다.

## 8. Settlement Event

제안하는 Settlement 메시지:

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

필드 의미:

| 필드 | 의미 |
| --- | --- |
| `store_id` | Store |
| `ingredient_id` | Ingredient |
| `settled_sequence` | authoritative하게 확정한 마지막 inventory sequence |
| `settled_quantity` | 해당 sequence 직후 authoritative quantity |
| `settlement_version` | Settlement 갱신/교정 순서 |
| `settled_at` | 기준점을 확정한 시각 |
| `reconciliation_run_id` | 해당 5분 Reconciliation 실행 lineage |

이 구조는 현재 구현 제안이며 실제 코드 작성 시 Contract schema로 고정한다.

## 9. Settlement를 Flink State에 적용하는 방법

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

으로 들어왔다고 하자.

Flink가 이미 1320까지 처리했기 때문에 `current_quantity_projection = 9200`으로 덮어쓰면 안 된다.

먼저:

```text
sequence <= 1300
```

의 Live Delta는 새 Settlement에 이미 포함된 것으로 보고 Projection 재계산용 state에서 제거한다.

그리고:

```text
sequence > 1300
```

인 Live Delta만 유지한다.

예를 들어:

```text
1301 = -200
1302 = -100
1310 = +100
1320 = -300

합계 = -500
```

이면:

```text
current_quantity_projection
= 9200 + (-500)
= 8700
```

으로 재계산한다.

Settlement 적용 후 DynamoDB 예시:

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

## 10. Flink 내부 State

DynamoDB에 노출하는 State보다 Flink 내부에는 Settlement 이후 Delta를 재계산할 수 있는 정보가 필요하다.

개념적으로:

```json
{
  "store_id": "store_001",
  "ingredient_id": "ingredient_beef",
  "settled_sequence": 1300,
  "settled_quantity": "9200",
  "settlement_version": 18,
  "last_applied_sequence": 1320,
  "post_settlement_live_deltas": {
    "1301": "-200",
    "1302": "-100",
    "1310": "100",
    "1320": "-300"
  },
  "recent_consumption_quantity_1h": "1500",
  "last_receipt_at": "2026-09-03T09:48:10+09:00"
}
```

실제 Flink serialization을 이 JSON 형태로 강제하는 것은 아니다. 핵심은 `settled base + post-settlement delta`를 재구성할 수 있다는 점이다.

## 11. Settlement 처리 규칙

### 오래된 Settlement

```text
incoming settlement_version < current settlement_version
→ ignore
```

### 같은 Settlement 재전송

동일 Settlement가 다시 들어와도 결과가 바뀌지 않도록 idempotent하게 처리한다.

### 같은 sequence에 대한 correction

`settlement_version`은 `settled_sequence`와 별개다.

예:

```json
{
  "settled_sequence": 1300,
  "settled_quantity": "9200",
  "settlement_version": 18
}
```

이후 correction:

```json
{
  "settled_sequence": 1300,
  "settled_quantity": "9250",
  "settlement_version": 19
}
```

같은 sequence에 대한 authoritative quantity 수정도 가능하다.

### 늦게 도착한 pre-settlement Event

Settlement 1300이 적용된 뒤 sequence 1298이 도착하면 Projection에 다시 더하지 않는다.

```text
incoming inventory_sequence <= settled_sequence
→ current projection delta로 재적용하지 않음
```

Audit/conflict 판단에는 사용할 수 있다.

## 12. 두 Kinesis Stream의 Ordering

추천 Stream:

```text
Realtime Event Kinesis
Settlement Kinesis
```

두 Stream 사이에는 전역 ordering이 없다.

따라서 정합성은 transport arrival order가 아니라 다음 값으로 판단한다.

```text
inventory_sequence
settled_sequence
settlement_version
```

Settlement Stream partition key도 논리적으로:

```text
store_id + ingredient_id
```

를 사용해 같은 Inventory Stream의 Settlement ordering을 유지하는 것이 좋다.

Flink에서는 두 Stream 모두 같은 `(store_id, ingredient_id)`로 `keyBy`한 뒤 연결한다.

```text
Realtime Inventory Stream ── keyBy ──┐
                                     ├─ Connected Keyed State
Settlement Stream ────────── keyBy ──┘
```

## 13. `store_realtime_sales`

Grain:

```text
store_id
```

입력:

```text
order_created
```

관리 값:

```text
store_id
recent_order_count_5m
today_order_count
today_sales_amount
provisional_updated_at
```

DynamoDB 예시:

```json
{
  "store_id": "store_001",
  "recent_order_count_5m": 7,
  "today_order_count": 184,
  "today_sales_amount": 2148000,
  "provisional_updated_at": "2026-09-03T10:25:05+09:00"
}
```

## 14. `store_menu_realtime_sales`

Grain:

```text
store_id + menu_id
```

입력:

```text
order_created.items[]
```

관리 값:

```text
store_id
menu_id
today_quantity_sold
today_order_count
today_sales_amount
provisional_updated_at
```

DynamoDB 예시:

```json
{
  "store_id": "store_001",
  "menu_id": "menu_burger_001",
  "today_quantity_sold": 63,
  "today_order_count": 51,
  "today_sales_amount": 535500,
  "provisional_updated_at": "2026-09-03T10:25:05+09:00"
}
```

## 15. 장애와 복구

Flink 장애 후 checkpoint/savepoint에서 keyed state를 복구하고 Kinesis를 replay한다.

복구 후에도 다음 입력이 Projection을 중복 변경하면 안 된다.

```text
old settlement
same settlement
already-applied live event
late pre-settlement event
```

DynamoDB State는 재구축 가능한 Realtime Projection이며 Event History의 Source of Truth가 아니다.

## 16. 최종 원칙

```text
PostgreSQL
= Operational Current Truth

Reconciliation Job
= 5분마다 authoritative checkpoint 생성

Settlement Kinesis
= checkpoint 전달

Flink
= Live Event + Settlement를 결합해 Current Projection 계산

DynamoDB
= Decision Service가 읽는 Current Read Model
```

Inventory Projection의 핵심식:

```text
current_quantity_projection
=
latest settled_quantity
+
all valid contiguous live deltas after settled_sequence
```

Forecast, Stockout Risk, Reorder Recommendation은 Flink가 아니라 Decision Service에서 계산한다.
