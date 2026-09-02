# TABLEPULSE Canonical Dataset Schema

## 1. 목적과 문서 경계

이 문서는 [Logical Model](data-platform-logical-model.md)의 Silver/Gold Dataset을
실제로 검증·저장하기 위한 Canonical Schema 기준이다. Grain, business key, Dedup,
Sequence, Replay 의미는 Logical Model이 Source of Truth이며, 이 문서는 그 결정을
Column/Type/Null/Validation Rule로 구체화한다.

이 문서는 Physical Storage나 Glue 제품 구성을 선택하지 않는다. 향후 Schema Registry,
Glue Catalog, table definition 중 어느 곳에 등록하더라도 여기의 logical schema를
기준으로 한다.

```text
EventEnvelope v1 Contract
        │ raw arrival 그대로 보존
        ▼
Bronze
        │ validate / event_id Dedup / sequence validation / canonicalize
        ▼
Silver Canonical Schema  ← 이 문서의 우선 대상
        ▼
Gold Output Schema       ← Store Manager serving 계약
```

## 2. 공통 규칙

| 규칙 | 정의 |
| --- | --- |
| Logical Type | `STRING`, `INTEGER`, `DECIMAL`, `TIMESTAMP`, `BOOLEAN`, `JSON`을 사용한다. 물리 엔진별 type은 여기서 결정하지 않는다. |
| Key | `event_id`는 Event identity/Dedup key다. Dataset의 business key 또는 row key와 같은 뜻이 아니다. |
| Time | `occurred_at`은 Canonical Event의 business event time이다. `ingested_at`은 EventEnvelope field가 아닌 ingestion metadata로, Realtime은 Outbox Worker의 Kinesis publish 시각, Historical은 S3 uploader의 upload 시작 시각이다. `processed_at`은 Silver 변환 완료 시각이다. Canonical timestamp는 UTC instant로 저장한다. |
| Decimal | Event의 Decimal 문자열은 `DECIMAL`로 파싱한다. binary floating point를 사용하지 않는다. |
| Historical / Realtime | `source`는 EventEnvelope v1의 required logical producer field이며 `historical-generator` 또는 `backend`다. `run_id`는 producer execution/run lineage다. 두 source는 같은 Canonical Schema를 사용한다. |
| Schema version | 현재 EventEnvelope는 `schema_version="1.0"`이다. Contract freeze 전에는 required field를 포함한 변경을 v1 안에서 정리할 수 있으며, 외부/운영 consumer가 안정화된 뒤 breaking change에는 major version을 올린다. Bronze는 원본 version을 보존하고, 미래 미지원 version은 reject/replay 대상으로 둔다. |

Silver Fact에는 아래 lineage metadata를 공통으로 둘 수 있다. `source`, `run_id`는
business key를 바꾸지 않으며, replay/debugging을 위한 값이다.

| Column | Type | Null | 의미 |
| --- | --- | --- | --- |
| `event_id` | STRING | no | source Event identity; Silver Dedup key |
| `source` | STRING | no | `historical-generator` 또는 `backend` logical producer lineage |
| `run_id` | STRING | no | Event producer run lineage |
| `event_schema_version` | STRING | no | 입력 EventEnvelope schema version |
| `ingested_at` | TIMESTAMP | no | Data Platform ingestion boundary 시각; Canonical EventEnvelope에는 없음 |
| `processed_at` | TIMESTAMP | no | Canonical transformation 완료 시각 |

`fact_order_item`처럼 한 Event가 여러 행을 만드는 경우에도 `event_id`는 동일하며,
deterministic row key를 함께 사용한다.

## 3. Bronze Ingestion Record

Bronze는 EventEnvelope v1을 대체하는 새 business schema가 아니다. Raw record의 Grain은
수신 arrival 1건이며 duplicate/out-of-order도 보존한다.

| Column | Type | Null | Key / validation |
| --- | --- | --- | --- |
| `bronze_event_id` | STRING | no | ingestion-record key; arrival마다 고유 |
| `event_id` | STRING | no | Envelope에서 추출; Bronze Dedup 금지 |
| `event_type` | STRING | no | Envelope에서 추출 |
| `schema_version` | STRING | no | Envelope에서 추출 |
| `domain` | STRING | no | v1 지원 경로에서는 `restaurant` |
| `occurred_at` | TIMESTAMP | no | timezone-aware Event time |
| `ingested_at` | TIMESTAMP | no | platform ingestion boundary time; wire record metadata |
| `source` | STRING | no | Envelope의 `historical-generator` / `backend` logical producer lineage |
| `run_id` | STRING | no | Envelope에서 추출 |
| `raw_event` | JSON | no | lossless normalized EventEnvelope wire document |
| `raw_payload` | JSON | yes | transport 원문이 `raw_event`와 다를 때 보존 |

`bronze_event_reject`는 `reject_id`, `raw_payload`, `ingested_at`, nullable canonical
`source`와 Event 식별자, `error_type`, `error_reason`, `replay_status`, `replayed_at`을
보존한다. parse 실패처럼 Envelope를 읽을 수 없는 경우 canonical `source`는 null이다.
Kinesis/Firehose/S3 ingress 정보가 필요하면 다른 ingestion metadata field로 둔다. Reject는
drop 대상이 아니라 수정 후 재처리할 Raw 입력이다.

## 4. Silver Fact Schema

### `fact_inventory_movement`

이 Dataset은 Stockout Intelligence의 중심 Fact다. `inventory_consumed`와
`inventory_received`를 Event type별 테이블로 분리하지 않고, 실제 Inventory State
Mutation이라는 하나의 business fact로 정규화한다.

**Grain:** 1행 = 한 `store_id + ingredient_id` Inventory mutation

**Identity / stream / order:**

```text
Dedup identity = event_id
Business stream = store_id + ingredient_id
Business order = inventory_sequence
```

| Column | Type | Null | Key / validation |
| --- | --- | --- | --- |
| `movement_key` | STRING | no | deterministic row key; v1에서는 `event_id` |
| `event_id` | STRING | no | unique Dedup key |
| `store_id` | STRING | no | inventory stream key, `dim_store` reference |
| `ingredient_id` | STRING | no | inventory stream key, `dim_ingredient` reference |
| `inventory_sequence` | INTEGER | no | positive; stream 안의 Business Mutation Version |
| `movement_type` | STRING | no | `CONSUMPTION` 또는 `RECEIPT` |
| `quantity_delta` | DECIMAL | no | CONSUMPTION은 음수, RECEIPT는 양수 |
| `remaining_quantity` | DECIMAL | no | mutation 직후 Event가 관측한 수량 |
| `unit` | STRING | no | ingredient 단위; `dim_ingredient`와 일치해야 함 |
| `order_id` | STRING | yes | CONSUMPTION에서 required, RECEIPT에서는 null |
| `purchase_order_id` | STRING | yes | RECEIPT에서 required, CONSUMPTION에서는 null |
| `occurred_at` | TIMESTAMP | no | mutation business time |
| 공통 lineage metadata | — | — | Section 2의 `event_id` 외 필드 적용 |

`inventory_received`는 이 Fact와 `fact_receipt`를 동시에 만든다. 같은
`(store_id, ingredient_id, inventory_sequence)`를 서로 다른 `event_id`가 주장하면
Dedup이 아니라 `sequence_conflict` Data Quality anomaly다. Sequence gap 또는
out-of-order arrival만으로 이 Fact를 버리거나 `remaining_quantity`를 수정하지 않는다.

### `fact_order`

**Grain:** 1행 = 확정 Order 1건

| Column | Type | Null | Key / validation |
| --- | --- | --- | --- |
| `order_id` | STRING | no | business key |
| `store_id` | STRING | no | `dim_store` reference |
| `total_amount` | INTEGER | no | v1 positive integer; currency/scale은 Contract 밖의 Data Gap |
| `item_count` | INTEGER | no | `items[]`의 distinct menu 수; 양의 정수 |
| `occurred_at` | TIMESTAMP | no | Order business time |
| `event_id` | STRING | no | unique Dedup/row key |
| 공통 lineage metadata | — | — | Section 2 적용 |

### `fact_order_item`

**Grain:** 1행 = Order 안의 distinct menu 1건

| Column | Type | Null | Key / validation |
| --- | --- | --- | --- |
| `order_item_key` | STRING | no | `event_id:menu_id`; deterministic row key |
| `event_id` | STRING | no | parent Event identity |
| `order_id` | STRING | no | `fact_order` reference |
| `store_id` | STRING | no | `dim_store` reference |
| `menu_id` | STRING | no | `dim_menu` reference |
| `quantity` | INTEGER | no | positive integer |
| `unit_price` | INTEGER | no | 주문 시점 price snapshot; positive integer |
| `line_amount` | INTEGER | no | `quantity × unit_price`와 같아야 함 |
| `occurred_at` | TIMESTAMP | no | parent Order business time |
| 공통 lineage metadata | — | — | Section 2 적용 |

### `fact_purchase_order`

**Grain:** 1행 = Purchase Order 1건

| Column | Type | Null | Key / validation |
| --- | --- | --- | --- |
| `purchase_order_id` | STRING | no | business key |
| `store_id` | STRING | no | `dim_store` reference |
| `supplier_id` | STRING | no | `dim_supplier` reference |
| `ingredient_id` | STRING | no | `dim_ingredient` reference |
| `ordered_quantity` | DECIMAL | no | positive Decimal |
| `unit` | STRING | no | ingredient unit |
| `expected_at` | TIMESTAMP | no | timezone-aware expected receipt time |
| `purchase_order_sequence` | INTEGER | no | v1 create Event에서는 `1` |
| `status` | STRING | no | v1 create Event에서는 `ORDERED` |
| `occurred_at` | TIMESTAMP | no | PO creation time |
| `event_id` | STRING | no | unique Dedup/row key |
| 공통 lineage metadata | — | — | Section 2 적용 |

### `fact_receipt`

**Grain:** 1행 = Receipt Event 1건

| Column | Type | Null | Key / validation |
| --- | --- | --- | --- |
| `receipt_key` | STRING | no | deterministic row key; v1에서는 `event_id` |
| `event_id` | STRING | no | unique Dedup key |
| `purchase_order_id` | STRING | no | `fact_purchase_order` reference |
| `store_id` | STRING | no | `dim_store` reference |
| `supplier_id` | STRING | no | `dim_supplier` reference |
| `ingredient_id` | STRING | no | `dim_ingredient` reference |
| `received_quantity` | DECIMAL | no | positive Decimal |
| `unit` | STRING | no | ingredient unit |
| `remaining_quantity` | DECIMAL | no | receipt 뒤 Event가 관측한 수량 |
| `inventory_sequence` | INTEGER | no | 해당 inventory stream mutation version |
| `purchase_order_sequence` | INTEGER | no | PO lifecycle mutation version |
| `occurred_at` | TIMESTAMP | no | receipt business time |
| 공통 lineage metadata | — | — | Section 2 적용 |

## 5. Reference / Dimension Schema

Reference는 current snapshot이며 자동 SCD2가 아니다. 아래 key와 필수 attribute는
Silver transformation 및 Gold 계산의 최소 입력이다.

| Dataset / Grain | Business key | 최소 Column |
| --- | --- | --- |
| `dim_area` / area 1건 | `area_id` | `area_id`, `region`, `district`, `commercial_type`, weekday/weekend/lunch/dinner demand index |
| `dim_store` / store 1건 | `store_id` | `store_id`, `name`, `area_id`, `store_size`, `seat_count`, `opened_at`, `is_active` |
| `dim_menu` / menu 1건 | `menu_id` | `menu_id`, `name`, `category` |
| `dim_ingredient` / ingredient 1건 | `ingredient_id` | `ingredient_id`, `name`, `unit`, `supplier_id` |
| `dim_supplier` / supplier 1건 | `supplier_id` | `supplier_id`, `name`, `lead_time_days` |
| `store_menu` / store-menu 1건 | `store_id + menu_id` | `store_id`, `menu_id`, `unit_price`, `is_active` |
| `menu_recipe` / menu-ingredient 1건 | `menu_id + ingredient_id` | `menu_id`, `ingredient_id`, `required_quantity`, `unit` |
| `store_reorder_policy` / store-ingredient 1건 | `store_id + ingredient_id` | policy의 target/reorder threshold와 필요한 unit metadata |

`menu_recipe`는 별도의 `dim_recipe`가 아니라 menu와 ingredient의 bridge/reference다.
Historical BOM 및 supplier lead-time history가 없으므로 reference snapshot version은
replay reproducibility를 위한 식별자이지 과거 reference 상태를 자동으로 복원하는
기능이 아니다.

## 6. Gold Output Schema

Gold는 Store Manager API/UI를 위한 materialized output이다. Gold가 PostgreSQL의
Operational State를 대체하지 않는다는 점을 각 Schema에서 유지한다.

### Realtime Serving Projection과 Authoritative Gold

아래 Dataset의 Schema와 Grain은 Realtime serving projection과 periodic authoritative Gold가
공유한다. 단 두 저장 결과의 freshness와 recovery 책임은 다르다. Realtime serving은
Flink가 최근 projection/correction state로 갱신하고, authoritative Gold는 periodic batch가
Silver Iceberg에서 생성한다. 둘 다 PostgreSQL Operational State를 대체하지 않는다.

| Dataset / Grain | 필수 Column | Validation |
| --- | --- | --- |
| `store_recent_menu_sales` / store-menu-window | `store_id`, `menu_id`, `window_start`, `window_end`, `quantity_sold`, `order_count`, `sales_amount`, `sales_rate_per_hour`, nullable `baseline_rate`, nullable `change_vs_baseline`, `as_of` | window가 유효하고 `window_end > window_start`; Event time 기준 집계 |
| `store_ingredient_consumption_rate` / store-ingredient-window | `store_id`, `ingredient_id`, `window_start`, `window_end`, `consumed_quantity`, `consumption_rate_per_hour`, `as_of` | CONSUMPTION movement만 사용; 수량/rate는 0 이상 |

### 알고리즘 확정 전의 Hybrid Gold 계약

다음 Dataset은 Grain과 입력/출력 의미는 고정하지만, 계산식·horizon·risk scoring은
아직 확정하지 않았다. 지금 Schema는 serving contract의 최소 shape이며 algorithm version을
포함해 재계산 결과를 구분한다.

| Dataset / Grain | 최소 Column | 중요한 제약 |
| --- | --- | --- |
| `store_inventory_projection` / store-ingredient-as-of-horizon | `store_id`, `ingredient_id`, `as_of`, `forecast_horizon_minutes`, `observed_quantity`, `expected_consumption`, `expected_quantity`, nullable `expected_depletion_at`, `algorithm_version` | `observed_quantity`는 Event-derived observation이며 Operational inventory가 아님 |
| `store_stockout_risk` / store-ingredient-as-of-horizon | `store_id`, `ingredient_id`, `as_of`, `forecast_horizon_minutes`, `observed_quantity`, `expected_consumption`, `expected_quantity`, nullable `expected_depletion_at`, `lead_time_hours`, `risk_score`, `risk_level`, `algorithm_version` | Projection과 lead time을 참조; risk score/level 공식은 OPEN |
| `store_reorder_recommendation` / store-ingredient-as-of | `store_id`, `ingredient_id`, `as_of`, `observed_quantity`, nullable `expected_depletion_at`, `lead_time_hours`, `recommended_order_at`, `recommended_quantity`, `stockout_risk`, `reason`, `algorithm_version` | 자동 PO가 아닌 manager decision input |

## 7. Validation과 Replay 기대 수준

| 검증 단계 | 반드시 확인할 것 | 실패 처리 |
| --- | --- | --- |
| Bronze ingestion | parse, Envelope 필수 field, 지원 domain/version/type | `bronze_event_reject`에 원문과 사유 보존 |
| Silver Dedup | `event_id`가 이미 Canonicalized 되었는지 | duplicate Fact를 만들지 않음; Bronze arrival은 유지 |
| Silver Fact | row key, type/null, line amount, movement 방향, required nullable reference | invalid input은 Fact로 쓰지 않고 Data Quality/Reject 정책에 따라 조사 |
| Sequence | normal/gap/out-of-order/stale/`sequence_conflict` | valid Fact는 보존하고 anomaly를 기록; global reorder를 강제하지 않음 |
| Realtime recovery | checkpoint, Bronze/Flink metadata, settled sequence | checkpoint recovery 후 targeted settlement 또는 영향 partition/window 재처리 |
| Replay | 같은 Bronze 범위, transformer version, reference snapshot/version | full/period rebuild는 transformation bug, data correction, 장기 rebuild에 사용 |

### Registry/Catalog 적용 시점

현재 EventEnvelope v1은 producer와 transport 사이의 **Event schema**다. 향후 Schema
Registry를 쓴다면 v1 Event와, 필요할 경우 Silver Fact를 stream으로 전달하는 별도
Canonical message schema를 각각 version 관리한다.

반면 Silver/Gold가 file/table 형태로 저장될 때는 table schema와 Catalog가 더 직접적인
검증 대상일 수 있다. 어느 제품을 선택하더라도 다음을 섞지 않는다.

```text
EventEnvelope v1 schema       = Raw Event wire validation
Canonical Silver/Gold schema  = transformation output/table validation
Physical Registry/Catalog     = 이후 기술 선택 사항
```

이 문서만으로는 Contract v1 변경이 필요하지 않다. 현재 v1은 Raw 보존, Canonical Fact
fan-out, `event_id` Dedup, inventory/PO Sequence validation에 필요한 필드를 제공한다.
currency/금액 scale, Historical reference history, late Event 허용 시간, Gold algorithm은
Schema Registry 문제와 분리된 Data Gap/Open Question이다.
