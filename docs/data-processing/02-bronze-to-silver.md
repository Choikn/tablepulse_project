# Bronze → Silver Fact 변환

## 1. 처리 흐름

Silver에서는 Event 구조를 그대로 분석하지 않고 실제 비즈니스 사실 단위로 펼친다.

```text
order_created 1건
├─→ fact_order 1행
└─→ fact_order_item N행

inventory_consumed 1건
└─→ fact_inventory_movement 1행

purchase_order_created 1건
└─→ fact_purchase_order 1행

inventory_received 1건
├─→ fact_receipt 1행
└─→ fact_inventory_movement 1행
```

Silver canonicalization은 `event_id`를 기준으로 idempotent하게 처리한다.

## 2. 공통 Lineage

각 Silver Fact에는 원본 Event와 transform 실행을 추적할 수 있도록 다음 정보를 유지한다.

```text
event_id
source
run_id
event_schema_version
ingested_at
processed_at
processing_run_id
```

`event_schema_version`에는 원본 EventEnvelope의 `schema_version`을 기록한다.
`processing_run_id`는 동일 Bronze 범위를 처리한 Batch 실행 lineage다. business
event의 identity가 아니며, `event_id`와 혼용하지 않는다.

## 3. `fact_order`

입력은 `order_created`다.

Grain은 주문 1건이다.

```text
order_id
store_id
total_amount
occurred_at
+ common lineage
```

`items[]`는 `fact_order`에 중첩해서 저장하지 않고 `fact_order_item`으로 분리한다.

## 4. `fact_order_item`

`order_created.items[]`를 펼쳐서 만든다.

```text
order_created
├─ item A ─→ fact_order_item
├─ item B ─→ fact_order_item
└─ item C ─→ fact_order_item
```

Grain은 주문 안의 distinct menu다.

```text
order_id + menu_id
```

저장 값은 원본 Contract에서 직접 얻을 수 있는 값으로 구성한다.

```text
order_id
store_id
menu_id
quantity
unit_price
occurred_at
+ common lineage
```

따라서 `fact_order : fact_order_item` 관계는 `1:N`이다.

주문의 메뉴 종류 수가 필요하면 `fact_order_item`을 count하고, 총 판매 수량이 필요하면 `quantity`를 합산한다. 의미가 다른 두 값을 하나의 모호한 `item_count` 필드로 저장하지 않는다.

## 5. `fact_inventory_movement`

재고 증가와 감소를 공통 형식으로 저장한다.

Grain은 재고 mutation을 발생시킨 Event 1건이며 `event_id`로 식별한다.

```text
event_id
store_id
ingredient_id
inventory_sequence
movement_type
quantity_delta
remaining_quantity
unit
order_id
purchase_order_id
occurred_at
+ common lineage
```

### `inventory_consumed` 변환

```text
movement_type = CONSUMPTION
quantity_delta = -consumed_quantity
order_id = Event의 order_id
purchase_order_id = null
```

### `inventory_received` 변환

```text
movement_type = RECEIPT
quantity_delta = +received_quantity
order_id = null
purchase_order_id = Event의 purchase_order_id
```

`inventory_sequence`의 scope는 `(store_id, ingredient_id)`다. 동일 stream에서 같은 sequence를 서로 다른 Event가 주장하면 정상적인 중복으로 처리하지 않고 sequence conflict로 다룬다.

## 6. `fact_purchase_order`

입력은 `purchase_order_created`다.

현재 v1에서는 Purchase Order 하나가 Ingredient 하나를 대상으로 한다.

Grain:

```text
purchase_order_id
```

저장:

```text
purchase_order_id
store_id
supplier_id
ingredient_id
ordered_quantity
unit
expected_at
purchase_order_sequence
occurred_at
+ common lineage
```

현재 Event Contract에 없는 Purchase Order 상태값을 이 Fact의 원본 필드처럼 만들지 않는다.

## 7. `fact_receipt`

입력은 `inventory_received`다.

Grain은 Receipt Event 1건이며 `event_id`로 식별한다.

```text
event_id
purchase_order_id
store_id
supplier_id
ingredient_id
received_quantity
unit
remaining_quantity
inventory_sequence
purchase_order_sequence
occurred_at
+ common lineage
```

같은 `inventory_received` Event는 동시에 `fact_inventory_movement`의 `RECEIPT` 행도 만든다.

## 8. 관계

```text
fact_order
   │ 1:N
   ▼
fact_order_item

fact_order
   │ order_id
   ▼
fact_inventory_movement
   movement_type = CONSUMPTION

fact_purchase_order
   │ purchase_order_id
   ▼
fact_receipt

inventory_received Event
   ├─→ fact_receipt
   └─→ fact_inventory_movement(RECEIPT)
```

## 9. 처리 규칙

Silver에서는 다음을 수행한다.

- Event Contract validation
- `event_id` 기반 deduplication
- Decimal 문자열을 분석 가능한 Decimal로 변환
- `items[]` flatten
- 소비/입고를 signed `quantity_delta`로 표준화
- 원본 Event lineage 유지
- invalid Event를 정상 Fact에 섞지 않음

Sequence gap이나 out-of-order arrival은 재고 정확성 판단에 사용하지만, 그 이유만으로 Contract상 valid한 원본 Event를 삭제하지 않는다.

### 입력 범위와 재실행

Silver ETL은 두 가지 Bronze 입력 범위를 지원한다.

```text
realtime_date (기본)
→ target_date의 Realtime Bronze prefix를 처리

historical_run
→ historical_run_id 전체 Historical Bronze prefix를 처리
```

`historical_run`은 `bronze/historical/run_id=<run_id>/_SUCCESS`가 존재하는
완료된 Historical publish만 처리한다. 이 marker가 없으면 partial Historical
run을 분석 입력으로 사용하지 않는다.

동일 Bronze 범위와 동일 `processing_run_id`를 다시 실행해도 Fact의 Grain별
upsert key 때문에 중복 Fact 행이 추가되지 않는다. `processed_at`은 기존 Fact가
있으면 최초 처리 시각을 유지한다. 다른 `processing_run_id`는 별도 transform
lineage를 나타내며, replay 범위와 Fact identity는 바꾸지 않는다.

### Historical subset replacement

Historical correction/rebuild는 Silver 전체 overwrite가 아니라 기존 lineage로
식별되는 subset만 교체한다.

```text
source = historical-generator
AND run_id = replace_historical_run_id
```

새 candidate는 먼저 S3 Parquet artifact로 생성·검증한다. 검증이 끝나기 전에는
Current Silver snapshot을 변경하지 않는다. Fact별 publish는 동일 Iceberg
transaction 안에서 subset `DELETE`와 candidate `add_files()`를 함께 commit한다.
따라서 같은 Fact table에서는 Historical old subset이 사라진 뒤 candidate가 별도
commit으로 늦게 들어오는 상태가 없다.

이 과정은 `release_id`, active view, full-table overwrite를 사용하지 않는다.
Backend source row를 application이 read+union해 재작성하지도 않는다. Iceberg의
copy-on-write delete가 mixed file에서 delete predicate에 맞는 Historical row만
제거하고 Backend row는 그대로 보존한다.

Iceberg commit과 rollback은 table 단위다. 다섯 Fact의 중간 상태는 workflow가
Gold 실행을 gate해 외부 분석 결과로 사용하지 않는다. 이전 snapshot rollback은
후속 writer가 없는 경우의 단기 복구 수단이며, 후속 Backend commit이 확인되면
그 row 유실을 막기 위해 자동 snapshot rollback을 수행하지 않는다.

## 10. 다음 단계

Silver Facts는 두 방향에서 사용된다.

```text
Silver Facts
├─→ Historical Gold 계산
└─→ Reconciliation / 검증
```

현재 Realtime State는 Silver 테이블을 다시 읽어서 만드는 것이 아니라 Kinesis Event Stream을 Flink가 직접 처리한다.
