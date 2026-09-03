# Event 수집 및 Bronze 저장

## 1. 처리 흐름

```text
Historical Generator ───────────────→ S3 Bronze

Backend → Outbox → Kinesis → Firehose → S3 Bronze
```

Historical과 Realtime은 저장 경로는 다르지만 동일한 Event Contract를 사용한다. Bronze 이후 처리는 `source`가 다르다는 이유로 별도 스키마를 만들지 않는다.

## 2. 공통 EventEnvelope

모든 Event는 다음 필드를 가진다.

| 필드 | 의미 |
| --- | --- |
| `schema_version` | Event Contract 버전 |
| `event_id` | Event 고유 식별자 |
| `event_type` | Event 종류 |
| `domain` | 도메인 |
| `source` | Event 생성 주체 |
| `occurred_at` | 실제 비즈니스 사건 발생 시각 |
| `run_id` | 생성/실행 lineage |
| `data` | Event별 payload |

현재 Restaurant Domain에서 처리하는 Event Type은 다음 네 가지다.

```text
order_created
inventory_consumed
purchase_order_created
inventory_received
```

## 3. `order_created`

주문 한 건이 생성되었음을 의미한다.

```text
data
├─ order_id
├─ store_id
├─ items[]
│  ├─ menu_id
│  ├─ quantity
│  └─ unit_price
└─ total_amount
```

한 주문에는 여러 메뉴가 들어갈 수 있으므로 `items[]`는 N개가 될 수 있다. 현재 Contract에서는 한 주문 안에 동일한 `menu_id`를 중복해서 넣지 않는다.

## 4. `inventory_consumed`

Ingredient 하나가 실제 소비되어 재고가 감소한 사건이다.

```text
data
├─ store_id
├─ order_id
├─ ingredient_id
├─ consumed_quantity
├─ unit
├─ remaining_quantity
└─ inventory_sequence
```

한 주문이 여러 Ingredient를 소비하면 하나의 `order_created`와 연결된 여러 `inventory_consumed` Event가 발생할 수 있다.

`inventory_sequence`는 `(store_id, ingredient_id)` 재고 흐름의 mutation 순서를 나타낸다.

## 5. `purchase_order_created`

Ingredient 발주가 생성된 사건이다.

```text
data
├─ purchase_order_id
├─ store_id
├─ supplier_id
├─ ingredient_id
├─ ordered_quantity
├─ unit
├─ expected_at
└─ purchase_order_sequence
```

현재 v1 Contract에서 Purchase Order 하나는 Ingredient 하나를 대상으로 한다.

## 6. `inventory_received`

발주한 Ingredient가 실제 입고된 사건이다.

```text
data
├─ purchase_order_id
├─ store_id
├─ supplier_id
├─ ingredient_id
├─ received_quantity
├─ unit
├─ remaining_quantity
├─ inventory_sequence
└─ purchase_order_sequence
```

이 Event는 동시에 두 사실을 나타낸다.

```text
Purchase Order 입고
+
Inventory 증가
```

따라서 Silver에서는 `fact_receipt`와 `fact_inventory_movement` 양쪽의 입력으로 사용한다.

## 7. Bronze Record

Bronze에서는 Event를 분석용 구조로 변환하지 않는다. EventEnvelope을 보존하고 플랫폼 수신 시각인 `ingested_at`을 추가한다.

```text
schema_version
event_id
event_type
domain
source
occurred_at
run_id
data
ingested_at
```

별도의 `bronze_event_id`, `raw_event`, `raw_payload` wrapper를 만들지 않는다.

`event_id`가 중복되어도 Bronze 원본 이력 자체를 없애지 않는다. Deduplication은 Silver canonicalization 단계의 책임이다.

## 8. 시간의 의미

```text
occurred_at
= 비즈니스 사건이 실제 발생한 시각

ingested_at
= Data Platform이 Event를 수신한 시각
```

두 값은 서로 다를 수 있다. Historical Event도 과거의 `occurred_at`을 유지하고 실제 업로드 시각을 `ingested_at`으로 기록한다.

## 9. 다음 단계

Bronze의 출력은 `02-bronze-to-silver.md`의 입력이다.

```text
Bronze Event
    ↓
Event validation / deduplication / normalization
    ↓
Silver Facts
```
