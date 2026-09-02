# TABLEPULSE Data Platform Dataset Workload Requirements

## 1. 목적과 범위

이 문서는 Logical Model의 Dataset이 실제 운영에서 요구하는 Latency, Freshness,
Volume, write/update/query/replay 특성을 정의한다. 현재 Architecture Decision과 충돌하는
과거 requirement는 최신 결정에 맞춘다. PostgreSQL이 Operational Source of Truth라는
기존 결정은 유지한다.

상태 표기: **CONFIRMED**(현재 설계), **MEASURED**(실행 결과), **DERIVED**(측정값으로
계산), **PROPOSED**(MVP 권장 목표), **UNKNOWN**(운영 정보 미정).

## 2. Assumption / Evidence

| 항목 | 상태 | 근거 / 의미 |
| --- | --- | --- |
| Event Contract | CONFIRMED | 4 Event: order, consumption, PO creation, receipt |
| Delivery | CONFIRMED | at-least-once, potentially out-of-order |
| Bronze policy | CONFIRMED | duplicate/out-of-order arrival 보존; 공식 Replay Source |
| Realtime projection | CONFIRMED | Flink가 serving projection/correction/Dedup·Sequence·window metadata를 처리; authoritative Silver history가 아님 |
| Authoritative Silver/Gold | CONFIRMED | S3 Bronze에서 periodic batch로 생성; 목표 cadence는 하루 1~2회 |
| Reconciliation | CONFIRMED | closed 5-minute ingest window + grace 후 Bronze/Flink metadata 비교; Silver/Gold 5분 생성이 아님 |
| Silver dedup | CONFIRMED | `event_id` 기준 |
| inventory ordering | CONFIRMED | `(store_id,ingredient_id)` + `inventory_sequence` |
| PO ordering | CONFIRMED | `purchase_order_id` + `purchase_order_sequence` |
| 6개월 Historical | MEASURED | 12,897 events, 2,190 `order_created`, 10,617 consumption, PO/receipt 각 45 |
| events per order | DERIVED | 약 5.89 events/order; BOM fan-out에 따라 변동 |
| 30일 Historical | DERIVED | 6개월 측정값을 단순 일할 환산하면 약 2.1k events, 약 365 orders; 운영 SLA가 아님 |
| Production traffic/SLA | UNKNOWN | 실제 매장 수, order/day, 동시 사용자 수 미정 |

`order_created` 1건은 `fact_order` 1행과 `fact_order_item` N행으로 fan-out된다.
`inventory_consumed`는 Order의 menu line 수가 아니라 aggregate ingredient mutation
수만큼 발생한다.

## 3. Dataset Requirement Matrix

| Dataset | Layer | Grain | Freshness | Volume | Write / Update | 주요 Query | Replay | Ordering | Correctness | Serving |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `bronze_event` | Bronze | 수신 arrival 1건 | 수신 즉시; **PROPOSED** near-realtime | append-heavy; 측정 12,897/6mo | APPEND_ONLY / mutation 없음 | time/source/type scan, full replay | YES, official source | arrival 순서 보존 | HIGH | internal |
| `bronze_event_reject` | Bronze | reject 1건 | reject 발생 후 빠른 가시화 **PROPOSED** | 정상 시 low, 배포 오류 시 burst | APPEND_ONLY / replay status 갱신 가능 | type/time/source 조사 | YES, corrected replay | 해당 없음 | HIGH | operations |
| `fact_order` | Silver | Order 1건 | periodic batch; **CONFIRMED** 목표 하루 1~2회 | 약 order 수 | APPEND_ONLY + event_id dedup | store/time, order lookup | YES, Bronze rebuild | strict 불필요 | HIGH | authoritative analytical |
| `fact_order_item` | Silver | Order Item 1건 | periodic batch; **CONFIRMED** 목표 하루 1~2회 | order 대비 N배 | APPEND_ONLY + deterministic key dedup | store/menu/recent range, window SUM | YES | global ordering 불필요 | HIGH | authoritative analytical/Gold input |
| `fact_inventory_movement` | Silver | store+ingredient mutation 1건 | periodic batch; **CONFIRMED** 목표 하루 1~2회 | BOM fan-out; events/order의 주 구성 | APPEND_ONLY + dedup | store/ingredient recent range, long history | YES | per stream sequence validation | CRITICAL | authoritative analytical/Gold input |
| `fact_purchase_order` | Silver | PO 1건 | periodic batch; **CONFIRMED** 목표 하루 1~2회 | low | append/idempotent merge | PO/store/ingredient lifecycle | YES | PO sequence | HIGH | authoritative analytical |
| `fact_receipt` | Silver | Receipt 1건 | periodic batch; **CONFIRMED** 목표 하루 1~2회 | low | APPEND_ONLY + event_id dedup | PO/store/ingredient lookup | YES | inventory+PO sequence | HIGH | authoritative analytical |
| Reference / Dimension | Silver reference | reference version/row | batch acceptable; current snapshot **CONFIRMED** | low | SNAPSHOT_REPLACE / versioned distribution needed | key lookup, recipe/policy join | replay must use selected reference version | no event ordering | HIGH for recipe/policy | transformation input |
| `store_recent_menu_sales` | Gold | store+menu+window | authoritative batch 하루 1~2회; realtime serving 결과는 **PROPOSED** ≤5 min | window cardinality | batch rebuild; realtime projection은 window update/correction | recent store/menu window | YES, Silver rebuild | event-time window | HIGH | batch analytical + interactive serving |
| `store_ingredient_consumption_rate` | Gold | store+ingredient+window | authoritative batch 하루 1~2회; realtime serving 결과는 **PROPOSED** ≤5 min | window cardinality | batch rebuild; realtime projection은 window update/correction | recent store/ingredient window | YES | event-time + inventory sequence awareness | HIGH | batch analytical + interactive serving |
| `store_inventory_projection` | Gold | store+ingredient+as-of+horizon | settlement batch 하루 1~2회; live delta serving은 **PROPOSED** ≤5 min | store×ingredient×horizon | settled base rebuild + live delta correction | store inventory context | YES | settled/latest valid sequence observation | HIGH | batch analytical + interactive serving |
| `store_stockout_risk` | Gold | store+ingredient+as-of+horizon | settlement batch 하루 1~2회; realtime serving 결과는 **PROPOSED** ≤5 min | projection-scale | settled base rebuild + live delta correction | store risk list/detail | YES | inherits projection | HIGH | batch analytical + interactive serving |
| `store_reorder_recommendation` | Gold | store+ingredient+as-of | settlement batch 하루 1~2회; realtime serving 결과는 **PROPOSED** ≤5 min | risk-scale | settled base rebuild + live delta correction | manager recommendation list/detail | YES | inherits risk/projection | HIGH | batch analytical + interactive serving |
| `ops_data_quality_anomaly` | Operations | anomaly 1건 | near-realtime **PROPOSED** | normally low; incident burst | APPEND_ONLY / resolution annotation possible | type/time/stream investigation | not business replay; reproducible detection | sequence gap/conflict | HIGH | operations |

## 4. Bronze Workload

`bronze_event`는 high-write/low-mutation의 append workload다. Schema version
coexistence, invalid payload 보존, long historical scan, 특정 기간 또는 전체 replay가
필수다. Bronze duplicate는 제거하지 않으며 arrival order와 `ingested_at`을 보존한다.
Retention은 **PROPOSED: 프로젝트 수명 동안 Silver/Gold를 재생성할 수 있는 장기 보존**이다.

`bronze_event_reject`는 write량은 일반적으로 낮지만 bad Contract 배포 시 급증할 수 있다.
Reject rate와 error type의 최근 range scan이 필요하다. Retention은 장애 분석 및 수정 후
Replay를 지원할 기간 이상이어야 하며 정확한 기간은 **UNKNOWN**이다.

## 5. Silver Workload

Silver는 Bronze→Canonical transformation, `event_id` Dedup, Sequence validation,
fan-out, Historical/Realtime 통합, reference join을 수행한다. Fact는 mostly append
oriented이며 동일 deterministic identity는 Replay 시 중복 생성되지 않아야 한다.

### 핵심 Requirement Card — `fact_inventory_movement`

- **Purpose / Grain:** 실제 ingredient Inventory Mutation History; 1행=store+ingredient mutation.
- **Latency/Freshness:** authoritative Silver는 periodic batch(목표 하루 1~2회)다. 동일 stream의
  recent serving freshness는 Flink projection에서 **PROPOSED ≤5 min**이며 Silver SLA가 아니다.
- **Write/Update:** APPEND_ONLY, existing fact mutation 없음; Replay는 event_id merge.
- **Query:** store+ingredient 최근 movement, time-window consumption, 장기 historical scan,
  full/period replay.
- **Ordering:** global ordering 불필요. `(store_id,ingredient_id)` stream에서
  `inventory_sequence` normal/gap/out-of-order/stale/conflict를 검출해야 한다.
- **Correctness:** CRITICAL. 중복/누락은 consumption, projection, risk, recommendation을
  연쇄적으로 왜곡한다.
- **Failure Impact:** stale movement → stale rate → stale projection/risk/recommendation.

`fact_order_item`은 메뉴별 window aggregation과 장기 수요 분석을 위해 store/menu/time
range scan이 필요하다. `fact_purchase_order`와 `fact_receipt`은 low-volume lifecycle
lookup이 주된 workload이지만 receipt는 inventory movement와 함께 정확해야 한다.

## 6. Gold Workload와 Serving

Gold에는 authoritative batch output과 Realtime serving projection이라는 두 소비 경로가
있다. Store Manager UI/API는 realtime projection의 최근 store 기준 point lookup을 빠르게
조회한다. authoritative Gold는 periodic batch로 settlement/rebuild와 장기 분석에 사용한다.
MVP concurrency는 **UNKNOWN**이며 낮은 것으로 가정하지 않는다.

열린 window는 `WINDOW_UPDATE` 또는 재계산될 수 있고, late Event 도착 시 event-time
window를 수정할 수 있어야 한다. Projection/Risk/Recommendation은 latest observation,
baseline, lead time, policy가 변하면 `DERIVED_RECOMPUTE`된다. Gold는 모두 Silver에서
rebuild 가능해야 한다. 장기 보존 필요성은 Dataset별로 **PROPOSED**로 별도 결정한다;
recent serving 결과만 장기 보존이 반드시 필요한 것은 아니다.

Historical demand baseline은 Gold 계산에 필요하지만 Logical Model의 독립 Dataset으로
정의되지 않았다. 이는 새로운 Dataset을 임의로 추가하지 않는 **Gap / Open Question**이며,
장기간 `fact_order_item` scan과 event-time aggregation을 수행할 batch workload는 필요하다.

## 7. Reference / Dimension Workload

현재 Store/Area/Menu/Ingredient/Supplier/lead-time/BOM/reorder-policy는 low-volume
current snapshot이다. Transformation과 Gold 계산에서는 key lookup 및 recipe/policy join이
필요하다. Replay에서 어떤 reference snapshot/version을 사용할지 재현 가능해야 한다.
Historical BOM/lead-time history가 없으므로 과거 theoretical demand와 과거 supplier
조건의 완전한 재현은 불가능하다.

## 8. Observability / Data Quality Workload

Metric은 Business Gold와 분리한다. `event_ingestion_count`, Flink processing count/rate,
`ingestion_latency`, `processing_latency`, `end_to_end_latency`, `bronze_freshness`,
`silver_freshness`, duplicate/reject/sequence-gap/out-of-order/stale/conflict, replay
success/failure를 near-realtime으로 관측해야 한다.

`ingestion_latency=ingested_at-occurred_at`, `processing_latency=processed_at-ingested_at`,
`end_to_end_latency=processed_at-occurred_at`이다. `ingested_at`은 Canonical Event 생성
시각이 아니라 Data Platform ingestion boundary 시각이다. Realtime은 Outbox Worker의 Kinesis
publish record 생성 시각이고, Historical bulk upload는 uploader가 run 시작에 설정한 공통 UTC
시각이다. 따라서 Historical backfill의 큰 ingestion latency는 Realtime 지연 anomaly가 아니다.
negative latency는 anomaly다.
`ops_data_quality_anomaly`는 anomaly type/time/stream 기준 조사와 long incident-history
scan이 필요하다. metric 자체는 약간의 지연을 허용할 수 있지만 reject/gap 급증은 운영상
빠르게 확인되어야 한다.

## 9. Replay / Recovery Requirements

| 대상 | Replay | Source / Scope | Idempotency와 영향 |
| --- | --- | --- | --- |
| Bronze | 수신 재처리 아님 | 원본 arrival 보존 | duplicate도 보존 |
| Realtime projection | 필요 시 | checkpoint recovery 또는 Bronze의 영향 partition/window | `event_id`/sequence metadata로 targeted settlement; 작은 mismatch의 기본 대응 |
| Silver Facts | YES | Bronze 전체 또는 기간 | event_id/deterministic key; transformation bug, data correction, 장기 rebuild |
| Gold | YES | Silver 전체 또는 기간 | event-time window와 derived 결과 rebuild |
| anomaly | 재검출 가능 | Bronze/Silver sequence 상태 | business fact replay와 별도 운영 의미 |

Recovery 우선순위는 checkpoint recovery, targeted settlement, partition/window reprocess,
full replay/rebuild 순서다. 정상적인 작은 mismatch에 full replay를 기본 사용하지 않는다.
그러나 full replay scan과 period replay는 반드시 가능해야 한다.

## 10. 공통 Processing Requirements

- **R1:** Raw Event와 Reject를 append 형태로 장기 보존한다.
- **R2:** at-least-once delivery의 `event_id` Dedup을 Silver에서 idempotent하게 처리한다.
- **R3:** inventory 및 PO business stream의 Sequence anomaly를 검출·보존한다.
- **R4:** Event Time 기준 window aggregation과 late Event 재계산을 지원한다.
- **R5:** checkpoint recovery와 targeted settlement를 우선 지원하고, Bronze에서 Silver,
  Silver에서 Gold를 전체/기간 단위로 rebuild할 수 있다.
- **R6:** Near-Realtime serving projection과 periodic batch authoritative Silver/Gold를 함께 지원한다.
- **R7:** 장기간 historical scan, 특정 store/ingredient/menu recent range scan을 지원한다.
- **R8:** Gold를 UI/API에서 interactive하게 제공한다.
- **R9:** Freshness, Latency, duplicate, reject, replay, Sequence Quality를 관측한다.
- **R10:** Reference snapshot/version 선택을 Replay에서 재현 가능하게 한다.

## 11. Open Questions / Unknowns

Production stores, orders/day, events/day, peak concurrency, manager query concurrency,
실제 SLA, retention 기간, Gold horizon/window 수, late Event 허용 범위, baseline Dataset의
정확한 logical schema는 **UNKNOWN**이다. Realtime serving의 5분 목표는 CONFIRMED SLA가
아니라 Store 운영 판단을 위한 **PROPOSED** requirement다. 5-minute reconciliation은
Silver/Gold refresh cadence가 아니라 ingest correctness 검증 주기다.

## 12. Architecture 구현과 ADR에 넘길 평가 기준

다음 Architecture 구현은 다음 조건을 만족해야 한다. Near-Realtime serving projection,
event-time window aggregation, append-heavy Event History, at-least-once Dedup,
per-business-stream Sequence validation, full/period Replay, 장기 historical scan,
batch baseline 계산, interactive Gold serving, Data Quality/Freshness 관측, 그리고
Operational PostgreSQL과 Analytical Platform의 책임 분리를 지원해야 한다.
