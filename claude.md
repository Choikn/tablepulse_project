# TABLEPULSE — Claude Code 컨텍스트 

> 이 파일은 살아있는 문서입니다. 결정이 바뀌거나 새로 확정되면 직접 수정/추가하세요.
> 상세 기술 계약의 원본(SoT)은 **`docs/data-processing/01~05`** + `docs/data-platform-*` 문서입니다 —
> 이 파일은 그 요약본입니다. `claude.v2.md`는 이 파일의 압축 재작성본(참고용, 삭제 금지).
> Linear = WHY / roadmap / 팀 실행 순서, GitHub Issue = PR·code 추적 mirror, `docs/` = 기술 계약.

## 1. 프로젝트 한 줄 요약

음식점 주문·재고·발주 데이터를 수집·분석해서 품절 위험을 예측하고, 매장 관리자의
발주 의사결정을 지원하는 Human-in-the-loop 데이터 플랫폼. 완전 자동 발주는 하지 않음.

## 2. 책임 경계 (절대 흔들리면 안 되는 원칙)

```
PostgreSQL        = 현재 운영 상태의 Source of Truth (Operational Current Truth)
Bronze            = 실제 수신 Event History + 공식 Analytical Replay Source
Silver            = Canonical Atomic Business Fact History (event_id Dedup, Sequence validation)
Gold              = Historical Baseline + HQ Analytical Data
                    (느리게 변하는 지식, materialized, rebuild 가능. Settlement 확정치는 Gold에 안 둠)
Realtime Serving  = 최신 Realtime Current Read Model (Flink→DynamoDB, 재생성 가능한 projection)
Decision Layer    = Realtime Primitive + Gold Baseline + Operational Reference를
                    조회 시점에 조합해 계산하는 현재 의사결정 값
Ops               = Reconciliation / DQ / Processing / Settlement 감사 이력 (ops/settlement_history/ 등)
```

- 어떤 계층도 Silver/Gold/DynamoDB를 Operational Source of Truth로 만들지 않는다.
- **최종 Forecast / Stockout Risk / Reorder Recommendation은 Gold row나 DynamoDB에
  고정(materialize)하지 않는다.** Decision Service가 조회할 때마다 최신 realtime
  primitive + resolved baseline + reference를 결합해 다시 계산한다. Batch baseline이
  오래돼도 realtime primitive가 정상이면 조회 시 재계산.
- Global ordering 요구하지 않음. Inventory stream 기준은 `(store_id, ingredient_id)` +
  `inventory_sequence`, PO stream 기준은 `purchase_order_id` + `purchase_order_sequence`.
- Historical과 Realtime은 하나의 Canonical Timeline (같은 Contract, 같은 Silver 모델).
- Reconciliation/Settlement 현재 상태 기본식:
  `Current Serving State = Settled Base + cutoff 이후 Live Delta`.
  **cutoff는 window timestamp가 아니라 inventory business stream의 `settled_sequence`.**
- Gold와 Realtime Serving은 같은 결과를 두 벌 계산하지 않는다 (Classical Lambda Arch 아님).

## 3. 확정된 아키텍처

### 데이터 흐름 (정상 경로)

```
Backend(FastAPI) → PostgreSQL(Outbox 트랜잭션, source="backend" 포함된 EventEnvelope JSONB)
      ↓
Outbox Worker / Event Publisher (FOR UPDATE SKIP LOCKED) — Kinesis publish 직전 ingested_at 1회 설정
      ↓
Kinesis Data Streams (partition key = event_id)
      ├─ Amazon Data Firehose
      │    └─ Transform Lambda: 검증만 (JSON parse, 필수 필드, schema_version) — dedup 안 함
      │       ↓ (버퍼 60초 or size 도달 시 flush)
      │    S3 Bronze (정상 / _invalid 분리, plain 파일 + Athena External Table — Iceberg 요구 안 함)
      │
      └─ Managed Service for Apache Flink → DynamoDB Realtime Serving Projection

S3 Bronze
      ↓
[Periodic Batch — 하루 1~2회, EventBridge Scheduler → Step Functions →
 Lambda Controller(경량, 트리거/감시만) → Athena SQL]
      Bronze→Silver, Silver→Gold가 같은 워크플로우 안에서 순차로 이어짐
      ↓
S3 Silver Iceberg (append-only, event_id 기준 dedup) — fact_order/fact_order_item/
      fact_inventory_movement/fact_purchase_order/fact_receipt
      ↓
S3 Gold Iceberg (baseline은 partition recompute) — store/area/cohort
      × menu_sales / ingredient_consumption baseline
```

Settlement은 이 Batch 경로가 아니라 **TRE-29 Reconciliation**(5분 window의 Bronze vs Flink
count 대조 → FAIL 시 Targeted Settlement)이 Settlement Kinesis로 발행 → Flink가 Base
Correction (§3 Reconciliation).

### 실시간 경로 (별도, Silver를 직접 건드리지 않음)

```
Kinesis (동일 스트림 구독)
      ↓
Managed Service for Apache Flink
   - Contract Validation → event_id Dedup → Sequence/Time Check
   - KeyBy(store_id, ingredient_id) → Realtime Projection
   - Silver는 절대 안 씀 (중간 계산만)
      ↓
DynamoDB (재생성 가능한 Realtime Current Read Model)
   - Flink가 쓰는 것: realtime primitive 3종 (inventory_realtime_state / store_realtime_sales /
     store_menu_realtime_sales). settlement 값은 `inventory_realtime_state` **item 안에 embed**
     (별도 `SETTLEMENT#` item 두지 않음).
   - Flink가 절대 안 쓰는 것: Gold baseline, Decision 결과값
   - 최종 risk/recommendation은 DynamoDB에 없음 → Decision Service가 조회 시 계산
```

### Reconciliation (Self-healing, count 대조 모델 — TRE-29)

> `docs/data-processing/04` §7~9는 df218df에서 아래 count 대조 모델로 재작성됨 (이제
> CLAUDE.md와 일치). Reconciliation source는 **S3 Bronze + Athena**이고 PostgreSQL은
> 읽지 않는다 (§7 본문 명시). "5분마다 PostgreSQL을 읽어 무조건 Settlement 발행"하는
> PG poll 모델은 채택 안 함 (매 5분 DB poll 비효율).

```
EventBridge Scheduler(5분) → Detect Lambda (TRE-29): `floor(now_utc - lag, 5분)` window 1개
   Bronze raw_record_count  vs  Flink raw_source_count 비교
   (+ accounting 불변식, cumulative last_contiguous_sequence, unresolved gap state)
        │
   PASS/INCONCLUSIVE → ops 기록만 / FAIL → Step Functions (Targeted Settlement)
       ComputeCorrection Lambda: 해당 store/ingredient만 Athena targeted query →
         safe contiguous cutoff + settled_quantity(=cutoff 이벤트의 remaining_quantity)
         → Settlement Kinesis → Flink 적용 → Wait → ReVerify Lambda 재검증
```

**⚠️ 윈도우 계약 (TRE-25 ↔ TRE-29 반드시 일치)**:
- 윈도우 = `floor(ingested_at, 5분)` (`occurred_at` 아님), UTC
- Flink RECON 행은 윈도우 첫 이벤트 시각 + `WINDOW_MS + _GRACE_MS`(=10분) processing-time
  타이머 후 기록 → 최악 ~T+15분. Detect는 `recon_target_lag_minutes`(기본 20) 만큼
  뒤로 잡은 window를 검사하고, 행이 아직 없으면 **INCONCLUSIVE** 로 다음 tick 재시도.
- `accounted_count = parse_reject_count + contract_reject_count + duplicate_count + accepted_count`
- `Bronze raw_record_count == Flink raw_source_count` 이어야 PASS.
  `raw_source_count == accounted_count` 는 회귀 가드(현재 그래프에선 항등이지만
  레코드를 흘리는 경로가 생기면 즉시 FAIL).
- `settled_sequence`는 `last_contiguous_sequence`까지만 전진
- ⚠️ **S3 Bronze 시간 파티션은 KST(Asia/Seoul) 기준** (Firehose `custom_time_zone`), 반면
  윈도우/`ingested_at`은 UTC. TRE-29는 UTC 5분 윈도우를 KST(+9)로 변환해 `year/month/day/hour`
  파티션을 prune한 뒤, 그 안에서 `ingested_at`(UTC)으로 5분 window filter. KST는 DST 없이 항상 +9

**TRE-25가 제공** (완료): `RECON#WINDOW#` 메타데이터 row (`<project>-realtime` 테이블,
`RECON#STORE#<store_id>#INGREDIENT#<id>` / `WINDOW#<ts>`), settlement Kinesis + Flink consumer,
settlement 메시지 파서(`settlement.py`), stack output `realtime_table_name`/`settlement_stream_arn`.
**TRE-29가 소유** (구현됨 — `infra/modules/reconciliation/` + `infra/stacks/reconciliation/`):
Bronze `bronze_events` Athena external table(partition projection), Detect Lambda(Athena
count + Flink RECON 조회 + Transport/Accounting/Sequence 판정), Step Functions
Targeted Settlement(ComputeCorrection → Wait → ReVerify), EventBridge Scheduler(5분),
`ops/{reconciliation_result,data_quality_anomaly,settlement_history}/` writer,
Lambda/SFN/Scheduler IAM. Flink 쪽은 `raw_source_count`/`accounted_count` 필드 추가.

**Recovery 우선순위**:
`Checkpoint Recovery → Targeted Settlement → Partition/Window Reprocess → Full Replay/Rebuild`.

### Historical Simulator

Kinesis를 거치지 않고 S3 Bronze에 **직접** 적재 (Flink 접근 불가 — Batch만 처리).
Historical uploader가 mixed `events.jsonl`을 streaming read하여
`event_type + occurred_at business date`로 bounded chunk를 만들어 적재, 완료 후
run-level `_SUCCESS` marker 생성. 부트스트랩 `snapshot.json`은 별도 artifact로
PostgreSQL 최초 1회 초기화에만 사용 (Silver/Gold scan 대상 아님).

### 매장 운영

현재 매장 1개 기준. 운영자가 수동으로 오픈(10:00)/마감(22:00) 스크립트 실행 —
EventBridge 자동화 없음. RDS/Kinesis는 24/7 유지, FastAPI/Outbox Worker/Flink만
영업시간에만 가동.

### GenAI

Bedrock Agent 미사용. Router Lambda 패턴: 의도추출 LLM 호출 → PointLookup/AnalyticsQuery
직접 호출 → 응답포맷 LLM 호출 (고정 2회 LLM 호출).

### 오케스트레이션

**Airflow, Glue(ETL Job/Crawler), Spark/EMR 제거 — 서버리스로 통일.**
EventBridge + Step Functions + Lambda + Athena 조합으로 대체.

## 4. Event Contract

`contracts/restaurant-contract/`에 Avro(`.avsc`)로 정의:
`order_created`, `inventory_consumed`, `purchase_order_created`, `inventory_received`.

**EventEnvelope v1 required field** (`domain="restaurant"`, `schema_version="1.0"`):

```
schema_version, event_id, event_type, domain, source, occurred_at, run_id, data
```

- `source` = Canonical business Event를 처음 만든 logical producer = **`backend`** 또는
  **`historical-generator`**. Kinesis/Firehose/S3/Flink는 `source`를 바꾸지 않는다.
- `ingested_at`은 **EventEnvelope required field가 아님** — 플랫폼 유입 시각. Realtime은
  Outbox Worker가, Historical은 S3 uploader가 한 번 설정. Firehose/Flink가 다시 만들지 않음.
- **⚠️ S3 partition의 `source=realtime`과 Envelope의 `source=backend`는 다른 개념** —
  전자는 storage/ingestion 분류, 후자는 producer lineage. 혼동 금지.

**⚠️ Backend의 이벤트 fan-out (중요 — TRE-25 Flink 코드 작성 시 전제)**: 주문 1건이
들어오면 Backend가 PostgreSQL 트랜잭션 안에서 **Recipe/BOM 환산을 이미 끝내고**,
`order_created` 1건 + `inventory_consumed` N건(N=관련 재료 개수)을 **자동으로 같이**
Outbox에 저장/발행함. 즉 재료 단위 소비량은 `inventory_consumed` 이벤트 자체에
이미 들어있음 — **Flink가 Recipe/BOM을 다시 조인해서 재료 환산할 필요 없음**
(Flink는 그냥 이 필드를 읽어서 시간 윈도우로 집계만 하면 됨).

**⚠️ 실제 wire 필드는 `consumed_quantity`(양수 DECIMAL) + `remaining_quantity` +
`inventory_sequence`** — `quantity_delta`라는 필드는 없음. `quantity_delta`는 Silver
`fact_inventory_movement` 컬럼(소비 <0, 입고 >0)이며, Flink는 소비 이벤트에 스스로
음수 부호를 붙인다.

```
Order(치킨파스타 2개)
      ↓ Backend가 Recipe/BOM 조회해서 자동 환산
order_created × 1
inventory_consumed × N  (파스타면, 닭가슴살, 크림, 양파 각각 1건씩)
```

**Event → Silver Fact 매핑** (`docs/data-processing/02-bronze-to-silver.md` SoT):

| Source Event | Silver Fact |
| --- | --- |
| `order_created` | `fact_order`, `fact_order_item` (`order_item_key = event_id:menu_id`) |
| `inventory_consumed` | `fact_inventory_movement` (`movement_key`=v1 `event_id`, `quantity_delta<0`) |
| `purchase_order_created` | `fact_purchase_order` |
| `inventory_received` | `fact_receipt`, `fact_inventory_movement` (dual mapping, `quantity_delta>0`) |

`fact_inventory_movement`가 actual ingredient consumption/receipt의 authoritative
analytical history. `fact_order_item × menu_recipe`는 theoretical demand용이며
actual consumption을 대체하지 않는다.

**⚠️ "계약 정의"와 "실제 wire 바이트"를 혼동하지 말 것** (TRE-24에서 실제 코드로 확인됨):

```
Event 정의(스키마/검증 규칙) = Avro (.avsc, contracts 패키지)
실제 Kinesis wire 포맷       = JSON  ← outbox_worker.py가 정규화된 JSON을 그대로 PutRecords
```

`contracts/.../serialization/`에 `avro.py`, `json.py`가 둘 다 있지만, 실제 운영
경로(Outbox → Kinesis)는 **JSON 직렬화**를 씀. Firehose Transform Lambda는 base64
디코드 → `json.loads()`만 하면 됨 — Avro 디코딩(fastavro 등) 불필요.

- Parquet = 저장 포맷 (S3에 쌓을 때, wire 포맷과 다른 층위).
- Bronze에는 위 JSON을 그대로 정규화해서 저장 (`raw_event` 컬럼, lossless).
- Backend Outbox 전달은 at-least-once, potentially out-of-order.
- `event_id` = duplicate identity (dedup key). `inventory_sequence`,
  `purchase_order_sequence` = business mutation order (dedup key 아님, sequence 검증용).
- Decimal 문자열은 `DECIMAL`로 파싱 (binary float 금지).

## 5. Terraform 구조

```
infra/
├── bootstrap/        ← State S3 버킷만 생성 (완료됨, 손대지 않음)
├── modules/          ← 재사용 부품 (network·storage·streaming·realtime·reconciliation 구현됨;
│                        database·compute·batch·observability는 빈 스텁)
│     ├── realtime/       ← TRE-25: settlement Kinesis + DynamoDB serving 테이블 + MSF app + IAM
│     └── reconciliation/ ← TRE-29: bronze_events Glue table + Detect Lambda + SFN + Scheduler + IAM
│                            (Lambda 소스는 modules/reconciliation/src/, 순수 로직은 tests/로 검증)
└── stacks/           ← 실제 배포 단위, 각자 state 보유
    ├── foundation/        (VPC/Subnet — 완료됨)
    ├── realtime/          (storage + streaming + realtime 모듈 — 내가 담당)
    ├── reconciliation/    (reconciliation 모듈 — TRE-29, 내가 담당. realtime + application-batch remote state 소비)
    └── application-batch/ (ECS/RDS/Lambda/StepFunctions/EventBridge — 타 팀원)
```

- PyFlink 앱 코드는 Terraform 밖 **`flink/`** (top-level). `flink/scripts/build_bundle.sh`가
  `build/app.zip` 생성 → `s3://<lake>/system/flink/artifacts/`에 업로드 → `flink_app_bundle_s3_key`
  변수로 MSF app에 연결. 첫 apply는 placeholder key로도 통과(plan/validate), 실배포 전 갱신.

- **S3 Data Lake 버킷은 `stacks/realtime`이 소유** (TRE-24에서 생성). output
  `lake_bucket_name` / `lake_bucket_arn`을 `application-batch`가 remote state로 재사용.
  (과거 문서에 "foundation이 Data Lake 소유"라는 표기가 있었으나 현재 runbook 기준은
  realtime — 실제 terraform 코드로 재확인할 것.)
- State bucket 1개(`tablepulse-tfstate-<account-id>`), stack별 key로 분리. Data Lake
  버킷과는 별개.
- 리소스는 하나의 stack만 소유. 다른 stack에서 재생성 금지, `data source`로 조회
  (remote_state는 최후 수단).
- `backend.hcl` 안 씀 — 각 stack의 `backend.tf`에 직접 명시.
- VPC는 ECS↔RDS 연결에만 필수. Kinesis/Firehose/Flink는 VPC 없어도 시작 가능.

### S3 Data Lake logical layout (`data-platform-storage-layout.md`가 SoT)

```
s3://<lake-bucket>/
├── bronze/
│   ├── event_type=<event_type>/source=realtime/year=YYYY/month=MM/day=DD/hour=HH/
│   └── historical/run_id=<run_id>/event_type=<event_type>/year=YYYY/month=MM/day=DD/part-*.jsonl
├── reference/  <reference-dataset>/          (Gold Batch용 PostgreSQL Master 복제)
├── silver/  fact_order/ fact_order_item/ fact_inventory_movement/ fact_purchase_order/ fact_receipt/
├── gold/    {store,area,cohort}_{menu_sales,ingredient_consumption}_baseline/   (settlement 없음)
├── ops/     reconciliation_result/ data_quality_anomaly/ settlement_history/ processing_run/
├── bootstrap-snapshots/run_id=<run_id>/snapshot.json
└── system/  flink/{checkpoints,savepoints}/ athena-query-results/ batch-artifacts/
```

- storage-layout §3 트리엔 `system/flink/{checkpoints,savepoints}/`만 명시. MSF 앱 zip은
  `system/flink/artifacts/`에 업로드(terraform `flink_app_bundle_s3_key`) — SoT 문서에 이 경로 추가 필요.
- Silver/Gold = Iceberg + Parquet + Glue Data Catalog + Athena. Iceberg object path를
  business contract로 고정하지 않음. 초기 partition transform 후보: fact_order/fact_order_item
  `days(ordered_at)`, fact_inventory_movement `days(occurred_at)`, fact_purchase_order
  `days(ordered_at)`, fact_receipt `days(received_at)`.
- Reprocess는 `_reprocess_1` 같은 별도 partition 안 만들고 동일 logical range를 idempotent 재계산.
- Ops는 MVP에서 JSONL/Parquet로 시작, UPDATE/MERGE 필요한 dataset만 Iceberg 검토.

## 6. 작업 이력: TRE-25 — Managed Flink Realtime Projection + Settlement State (내 담당)

> **현재 작업 = TRE-29** (5분 DQ·Reconciliation + Targeted Settlement). §3 Reconciliation
> 블록 + `infra/modules/reconciliation/` + `infra/stacks/reconciliation/` 참고.
> **TRE-25는 완료** (아래는 TRE-25 배경/계약 원문, 참고용 유지).

**이전 작업(TRE-24, Kinesis/Firehose/Bronze/Data Lake 버킷)은 완료.**

**목적**: Kinesis 이벤트를 읽어 점주 화면에 필요한 최소 Realtime Serving Projection을
계산하고, Batch/Targeted Settlement가 전달하는 cutoff를 안전하게 반영할 수 있는
PyFlink state 구조를 만든다. 실시간 경로에서 Silver 전체를 생성하지 않음.

**Realtime Flow**:
```
Kinesis → Contract Validation → Dedup → Sequence/Time Check
   → KeyBy(store_id, ingredient_id) → Realtime Projection → DynamoDB
```

**Realtime Projection 범위**: current inventory projection, recent consumption rate,
expected depletion, short-term stockout risk (단, 최종 risk/recommendation은
Decision Service가 조회 시 계산 — Flink는 primitive만).

**Keyed State 구조** (`(store_id, ingredient_id)`별 독립, Flink 내부 보관, checkpoint 스냅샷):

```
ValueState: max_seen_sequence, last_contiguous_sequence
MapState:   pending gap 정보, correction bucket
```

**Settlement State** (최소 유지 항목):
```
settled_sequence / cutoff   ← cutoff = settled_sequence (window timestamp 아님)
settled_quantity
settlement_version           ← monotonic, stale version 무시
cutoff 이후 live delta
```

재고처럼 additive한 변화는 sequence별 이벤트를 장기 보관하지 않고 5분 correction
bucket으로 압축:
```
bucket_start / bucket_end / min_sequence / max_sequence / delta_sum / count
```
새 settlement 적용 시 cutoff 이하 완료 bucket은 제거, 미정산 tail만 유지.

**DynamoDB에 쓰는 값** — `docs/data-processing/04-realtime-processing.md` §2/§13/§14 SoT.
**물리 테이블은 serving 1개**, 아래 3 dataset을 담는다 (settlement 필드는 `inventory_realtime_state`
item 안에 embed — 별도 `SETTLEMENT#`/`RECON#` item 없음):

| Dataset (grain) | 필드 | 갱신 주체 |
| --- | --- | --- |
| `inventory_realtime_state` (`store_id`+`ingredient_id`) | `current_quantity_projection`(=settled_quantity + settled_sequence 이후 contiguous live delta), `unit`, `recent_consumption_quantity_1h`(최근 1h `consumed_quantity` **합**, CONSUMPTION만), `last_receipt_at`, `last_applied_sequence`, `settled_sequence`, `settled_quantity`, `settlement_version`, `provisional_updated_at` | Flink |
| `store_realtime_sales` (`store_id`) | `recent_order_count_5m`, `today_order_count`, `today_sales_amount`, `provisional_updated_at` | Flink |
| `store_menu_realtime_sales` (`store_id`+`menu_id`) | `today_quantity_sold`, `today_order_count`, `today_sales_amount`, `provisional_updated_at` | Flink |
| Gold baseline / Decision 결과값 | `baseline_*`, `forecast_*`, `stockout_risk` 등 | Silver→Gold(Athena) / Decision Service — **Flink가 절대 안 씀** |

- ⚠️ 저장 필드는 **`recent_consumption_quantity_1h`(1시간 수량 합)** — `rate`로 저장하지 않는다.
  `rate = quantity_1h / 1h` 변환은 **Decision Service**가 조회 시 수행 (§7, `05-decision-serving.md`).
- `inventory_received`는 `current_quantity_projection`·`last_receipt_at`에는 반영하되
  `recent_consumption_quantity_1h`에는 포함하지 않음.
- 늦게 온 과거 `inventory_received`가 더 오래된 `occurred_at`이면 arrival 순서로 덮어쓰지 않음.
- 최종 `stockout_risk` / `recommended_order_quantity` / `expected_depletion_at`는
  DynamoDB에 materialize 안 함 → Decision Service가 조회 시 계산 (§7).

**DynamoDB logical key** — 물리 테이블 **1개**(`<project>-realtime`), PK/SK prefix로 dataset 구분:

```
inventory_realtime_state    PK = STORE#<store_id>                        SK = INGREDIENT#<ingredient_id>
store_realtime_sales        PK = STORE#<store_id>                        SK = SALES
store_menu_realtime_sales   PK = STORE#<store_id>                        SK = MENU#<menu_id>       (날짜는 key 아님)
reconciliation_window       PK = RECON#STORE#<store_id>#INGREDIENT#<id>  SK = WINDOW#<YYYY-MM-DDTHH:MM>
                            (Flink가 write, TRE-29 Detect Lambda가 read. 필드: raw_source_count,
                             accounted_count, {accepted,duplicate,parse_reject,contract_reject}_count,
                             max_seen_sequence, last_contiguous_sequence, unresolved_gap_count, ttl)
```
- inventory/sales/menu-sales는 같은 PK(`STORE#<store_id>`)라 매장 단위 Query 1번으로 다 읽힘.
- 수치는 문자열이 아니라 **Number(Decimal)** 로 저장 (B4).
- 이 키 표기는 `docs/data-platform-storage-layout.md` §9에 추가되어야 함 (§11 규칙).

**Settlement 처리 규칙** (`04-realtime-processing.md` §11):
```
incoming settlement_version < current settlement_version   → ignore
같은 settlement 재전송                                      → idempotent (결과 불변)
settled_sequence는 같고 settled_quantity만 다른 correction  → 허용 (version만 증가)
incoming inventory_sequence <= settled_sequence            → live delta 재적용 안 함
```

**작업 범위**: Managed Flink application/IAM/runtime 설정, Kinesis source 연결,
shared event contract validation 연결, keyed state/checkpoint 구성, 5분 correction
bucket 구현, settlement event 처리(stale version 무시), DynamoDB realtime projection
sink, invalid event 분기, checkpoint/savepoint/재시작 기본 정책.

**완료 기준**:
- valid fixture가 realtime projection까지 통과
- settlement cutoff 적용되어 current state = settled base + live delta로 계산됨
- 오래된 settlement version 무시됨
- settled bucket은 state에서 제거됨
- 재시작 후 checkpoint 기반 state 복구 검증 가능

**Dimension 참조 / Broadcast State — 결론: 미사용 (TRE-25에서 확정)**: `inventory_consumed`가
이미 재료 단위 `consumed_quantity`를 담고 있어 Recipe/BOM 재조인 불필요. `store_menu_realtime_sales`
필드(`today_quantity_sold`/`order_count`/`sales_amount`)도 `order_created`만으로 전부 도출됨.
메뉴 이름 등 표시용 dimension은 serving/Decision 레이어 join 몫. → Flink Broadcast State 없음.

**SoT 정렬 진행 상황** (문서 재구조화 PR #40 이후 `docs/data-processing/04` 기준으로 코드 정렬)

| 항목 | 상태 |
| --- | --- |
| A1 소비량 필드 `rate`→`quantity` (`recent_consumption_quantity_1h`, rate 변환은 Decision) | ✅ 반영됨 |
| A2 settlement lineage `processing_run_id`→`reconciliation_run_id` | ✅ 반영됨 |
| A3 docstring/README 문서 경로 → `docs/data-processing/04` | ✅ 반영됨 |
| B1 DynamoDB **단일 테이블** `<project>-realtime`, settlement은 inventory item에 embed (`SETTLEMENT#` item / recon 테이블 제거) | ✅ 반영됨 |
| B3 sales 키에서 날짜 제거 (`SK = SALES` / `MENU#<menu_id>`), 모두 `PK = STORE#<store_id>` | ✅ 반영됨 |
| B4 수치는 DynamoDB Number(Decimal)로 저장 (문자열 아님) | ✅ (기존 구현 유지 + 결정 명시) |
| B2 reconciliation window metadata (`RECON#WINDOW#` row) | ✅ **TRE-29에서 consume + 필드 확장** — Detect Lambda가 이 행을 읽어 Bronze count와 대조. Flink 쪽 `input_record_count` → `raw_source_count` + `accounted_count` 로 분리(회귀 가드). 윈도우/grace 계약은 §3. 남은 것: flush를 event-time으로 전환(선택) |

**VPC/선행조건**: `Kinesis → Managed Flink → DynamoDB` 경로는 VPC 연결 불필요, VPC
Foundation 안 기다려도 됨. private resource(RDS 등) 접근이 실제로 필요해질 때만
VPC configuration 추가. TRE-20(Event Contract), TRE-22(Time & Correctness Policy),
TRE-24(Kinesis E2E) 선행 완료 필요 (TRE-21 Silver Contract는 TRE-26 쪽 선행조건이라
TRE-25엔 불필요).

**단계적 구현 범위**: TRE-25/26이 끝나도 바로 4종 이벤트를 다 처리할 필요 없음.
**TRE-27(Vertical Slice)은 `order_created` 하나만으로 먼저 E2E 검증**
(Kinesis→Flink→DynamoDB, Kinesis→Firehose→Bronze→Silver, 중복 전송 시 dedup 확인).
`inventory_consumed`/`inventory_received`/`purchase_order_created`와 sequence
continuity(`inventory_sequence` scope=`(store_id,ingredient_id)`,
`purchase_order_sequence` scope=`purchase_order_id`)는 **TRE-28에서 확장**. TRE-25
코드는 처음부터 4종 완벽 처리보다 `order_created` 경로 안정화를 먼저 목표로 함.

## 7. Decision Layer (조회 시점 계산 — `docs/data-processing/05-decision-serving.md`가 SoT)

Flink도 Batch도 아닌 **Decision Service**가 Store/HQ API 조회 시점에 계산:

```
Flink Realtime Primitive + Batch Gold Baseline + PostgreSQL Operational/Reference
        ↓  Decision Service
Forecast → Expected Depletion → Stockout Risk → Reorder Recommendation
```

**Cold Start Baseline Resolver**: `STORE → AREA → COHORT → REALTIME_ONLY`
- STORE 충분성: `MIN_STORE_HISTORY_DAYS`, `MIN_STORE_OBSERVATIONS` (config)
- Cohort v1 (ML similarity 미사용): `cohort_key = commercial_type + store_size_bucket + seat_count_bucket`
- baseline 없음 + recent 있음 → `REALTIME_ONLY` (`forecast_rate = recent_rate`)
- 둘 다 없음 → `forecast_status = INSUFFICIENT_DATA`

**Forecast Provider v1** = `BaselineBlendForecastProvider`:
```
recent_consumption_rate_per_hour   = recent_consumption_quantity_1h / 1h   ← Decision이 변환
forecast_consumption_rate_per_hour = alpha * recent_consumption_rate_per_hour
                                     + (1 - alpha) * resolved_baseline_rate
```
(Flink는 수량 합(`recent_consumption_quantity_1h`)만 저장. rate 변환·blend는 Decision Service.
`alpha`는 config. ML은 나중에 `ForecastProvider` 구현만 교체, downstream 계약 유지.)

**Inventory Forecast**:
```
expected_consumption = forecast_consumption_rate_per_hour * forecast_horizon_hours
expected_quantity    = current_quantity - expected_consumption
hours_to_depletion   = current_quantity / forecast_consumption_rate_per_hour   (rate>0)
expected_depletion_at = as_of + hours_to_depletion                  (rate=0 → null)
current_quantity <= 0 → 먼저 OUT_OF_STOCK
```

**Stockout Risk v1** (ingredient grain이 authoritative, 제품 UI엔 하나만 노출):
```
OUT_OF_STOCK  current_quantity <= 0
CRITICAL      hours_to_depletion <= lead_time_hours
HIGH          hours_to_depletion <= lead_time_hours + safety_buffer_hours
NORMAL        otherwise
UNKNOWN       forecast_status != READY
```

**Reorder Recommendation v1** (자동 PO 생성 안 함):
```
recommended_order_at = expected_depletion_at - lead_time_hours - safety_buffer_hours
target_quantity      = forecast_consumption_rate_per_hour * target_coverage_hours
recommended_quantity = max(0, target_quantity - current_quantity - outstanding_incoming_quantity)
```

**Menu Risk 표현**: `Ingredient Risk + menu_recipe → affected menus`. 정교한 menu
stockout forecast가 아님 (UI naming에서 이 차이 숨기지 않음).

**Freshness/Correctness**: realtime primitive freshness breach / unresolved sequence
gap / reconciliation FAIL / baseline missing 시 결과를 degraded/stale로 표시.

## 8. 확정된 것 (Decided)

| 항목 | 결정 |
| --- | --- |
| 리전 | **서울(ap-northeast-2) 아님.** 정확한 리전값은 `stacks/*/terraform.tfvars` 실제 값으로 재확인 (과거 ca-central-1 논의 있었음 — 코드 기준으로 통일) |
| Bronze→Silver→Gold 엔진 | **Athena SQL로 통일.** Lambda는 트리거/감시(Lightweight Controller)만 |
| Iceberg | **Silver/Gold만 채택.** Bronze는 plain 파일 + Athena External Table |
| Glue Data Catalog | **사용 확정** (메타스토어). Glue ETL/Crawler/Spark/EMR은 미사용 |
| 오케스트레이션 | Airflow 미채택. EventBridge+StepFunctions+Lambda+Athena로 통일 |
| Batch 구조 | Silver→Gold를 **하나의 Step Functions 워크플로우 안에서 순차 실행**. cadence 하루 1~2회 (5분은 Silver/Gold 주기 아님) |
| 실시간 처리 | Kinesis → Managed Flink → DynamoDB (Silver 미접촉), VPC 불필요 |
| PyFlink 앱 위치 | top-level **`flink/`** (독립 uv 프로젝트, `restaurant-contract` path dep). MSF runtime이 PyFlink 제공 → 번들엔 미포함 |
| Settlement 전달 채널 (TRE-25) | **전용 Kinesis 스트림** `<project>-settlement-events` (PROVISIONED 1 shard — 저빈도라 ON_DEMAND는 과금 낭비). flat JSON control message(`store_id`,`ingredient_id`,`settled_sequence`,`settled_quantity`,`settlement_version`,`settled_at`,`reconciliation_run_id`), `settlement_version` monotonic. partition key 논리적으로 `(store_id, ingredient_id)` |
| Realtime DynamoDB 테이블 (TRE-25) | **단일 테이블** `<project>-realtime` (single-table). PK/SK prefix로 dataset 구분: `STORE#<id>`+`INGREDIENT#<id>`/`SALES`/`MENU#<menu_id>`, `RECON#…`+`WINDOW#<ts>`(Flink write / TRE-29 read). settlement 값은 `inventory_realtime_state` item에 embed. 수치는 Number(Decimal) |
| Flink Broadcast State | **미사용** — `store_menu_realtime_sales` 필드는 `order_created`만으로 도출. 메뉴 이름은 serving/Decision join |
| Sequence gap grace | job property `sequence_gap_grace_ms` (기본 120000), 운영 조정 |
| Decision Layer | **최종 Forecast/Risk/Recommendation은 Gold/DynamoDB에 고정 안 함** — Decision Service가 조회 시 realtime primitive + resolved baseline + reference로 계산 |
| Cold Start fallback | `STORE → AREA → COHORT → REALTIME_ONLY` (Baseline Resolver의 input 선택 문제) |
| Forecast v1 | `BaselineBlendForecastProvider`, `forecast_rate = α·recent + (1-α)·baseline` (α는 config) |
| Reconciliation 검사 기준시각 | 윈도우·`ingested_at` = **UTC**, 5분 grace (13:10 실행 시 13:00~13:05 창). S3 Bronze 시간 파티션 = **KST**(Firehose `custom_time_zone="Asia/Seoul"`) → TRE-29가 prune 시 +9 변환 |
| Gold serving store | **DynamoDB로 확정** (별도 서빙 DB 불필요) |
| S3 Data Lake 버킷 소유 | **`stacks/realtime`** (TRE-24), output `lake_bucket_name`/`lake_bucket_arn` |
| Transport | Kinesis로 확정 (Kafka·self-managed Flink 미채택) |
| GenAI | Bedrock Agent 미사용, Router Lambda 패턴 (고정 2회 LLM 호출) |
| 매장 수 | 1개 (Map state 등 매장별 병렬 처리 불필요) |
| Event 계약 정의 | Avro (`.avsc`, contracts 패키지) — 스키마/검증 규칙. EventEnvelope v1, `schema_version="1.0"`, `domain="restaurant"` |
| Envelope `source` 값 | `backend` 또는 `historical-generator` (transport metadata 아님) |
| 실제 Kinesis wire 포맷 | **JSON** (outbox_worker가 정규화해서 직렬화) — Avro 아님 |
| Firehose 버퍼 | 60초 (또는 size 도달 시, 더 빠른 쪽) |
| Dedup 기준 | `event_id` (Bronze에선 안 함, Silver/Flink에서 함) |
| Lead time 단위 | `lead_time_hours`로 통일 |
| dbt / Redis·OpenSearch serving | Deferred (필요성 커지면 재평가) |

## 9. 미확정 / Open Questions

| 항목 | 상태 |
| --- | --- |
| Retention 기간 | Bronze/Silver/Gold/Ops 각각 보존 기간 미정 (config/policy) |
| Reference snapshot 버전 관리 방식 | 미정 (architecture-evaluation §9 ADR handoff 항목 7) |
| Silver/Gold 실패 시 재시도 단위 | Step Functions에서 Silver/Gold 단계를 별도 State로 독립 재시도할지 — 명시 안 됨, TRE-26/31 시 확인 |
| config/policy 값 (contract 아님) | `alpha`, `MIN_STORE_HISTORY_DAYS`, `MIN_STORE_OBSERVATIONS`, `safety_buffer_hours`, `target_coverage_hours`, forecast horizon, `store_size_bucket`/`seat_count_bucket` 경계, late-event 허용 범위 — 운영/실험으로 조정 |
| Production 규모 / SLA | store count, peak throughput, manager concurrency, exact SLA 미정 (개발 baseline만 존재) |

### 최근 해소됨 (참고)

- ~~문서 구조~~ → PR #40에서 `docs/data-processing/01~05` 신설. 기존 `data-platform-logical-model.md` /
  `data-platform-canonical-schemas.md` / `data-product-serving-contract.md`는 **삭제**되고 그 내용이
  01~05로 이동. `data-platform-storage-layout.md`는 재작성됨.
- ~~Stockout risk 계산식 / recommendation 알고리즘~~ → `docs/data-processing/05-decision-serving.md`에 v1 확정 (config 값만 미정).
- ~~Flink checkpoint/savepoint 경로~~ → `system/flink/{checkpoints,savepoints}/` (storage-layout §3).
  MSF는 checkpoint/savepoint를 **서비스 관리** 스토리지에 둠 — 번들 zip만 `system/flink/artifacts/`에서 읽음.
- ~~Settlement 전달 채널~~ → 전용 Kinesis 스트림 (§8). 메시지 스키마는 `04-realtime-processing.md` §8.
- ~~Flink Broadcast State 용도~~ → 미사용 (§8, §6 Dimension 참조 항목).
- ~~Realtime DynamoDB 물리 테이블 구조~~ → **단일 테이블 `<project>-realtime`**, PK/SK prefix로 dataset 구분.
  settlement 값은 `inventory_realtime_state` item에 embed. 수치는 Number(Decimal). (코드·terraform 반영됨)
- ~~sales 키 날짜 포함 여부~~ → 날짜 제거. `SK = SALES` / `MENU#<menu_id>`, PK는 `STORE#<store_id>` 공유.
- ~~Sequence gap grace 값~~ → job property `sequence_gap_grace_ms` 기본 120000.
- ~~Reconciliation 모델 (`04` §7~9 PG poll vs count 대조)~~ → **count 대조 + TRE-29 유지**.
  `04` §7~9는 df218df에서 이 count 대조 모델로 재작성됨 (PG poll 서술 제거, "PostgreSQL 안 읽음" 명시).
  `RECON#WINDOW#` 메타데이터는 TRE-25가 계속 생성. 윈도우/grace 계약은 §3.

## 10. 참고 문서 (`docs/` = technical source of truth)

| 문서 | 담당 질문 |
| --- | --- |
| `data-processing/01-event-bronze.md` | EventEnvelope, Realtime/Historical Bronze 적재, `ingested_at`, dedup identity |
| `data-processing/02-bronze-to-silver.md` | Event → Silver Fact 매핑, `event_id` idempotency, sequence 검증 |
| `data-processing/03-reference-and-gold.md` | Reference Snapshot, Gold Historical Baseline (store/area/cohort) |
| `data-processing/04-realtime-processing.md` | **Kinesis→Flink→DynamoDB Realtime** — `inventory_realtime_state` 필드, settled base + post-cutoff delta, settlement 처리 규칙, sales dataset, 복구. §7~9 Reconciliation은 count 대조 모델(Bronze+Athena, PostgreSQL 안 읽음) — §3 참고 |
| `data-processing/05-decision-serving.md` | **Forecast / Cold Start / Stockout Risk / Reorder Recommendation** — rate 변환, `BaselineBlend`, 계산식, 응답 필드 |
| `data-platform-storage-layout.md` | **물리 저장 구조/파티션/키 계약** — S3 prefix 트리, Bronze layout, DynamoDB logical key |
| `data-platform-workload-requirements.md` | dataset별 Freshness/Write/Query/Replay 특성, 요구사항, Recovery priority |
| `data-platform-architecture-evaluation.md` | 선택한 Architecture와 근거, 미채택(Kafka/self-managed Flink/dbt 등), ADR handoff |
| `historical-batch-smoke-runbook.md` | Historical `events.jsonl` → Bronze → Silver → Baseline 1회 smoke 검증 절차 |

## 11. AI Agent 작업 규칙 (`claude.v2.md` §11에서)

- 존재하지 않는 field/schema를 임의로 만들지 않는다. Event Contract는 실제 `restaurant-contract` 확인.
- Data processing 변경 전 `docs/data-processing/01~05` 확인. Storage 변경은 `data-platform-storage-layout.md`도 같은 PR에서 갱신.
- PostgreSQL Operational Truth와 DynamoDB Realtime Projection을 혼동하지 않는다.
- Historical `events.jsonl`과 `snapshot.json`을 같은 용도로 쓰지 않는다.
- Realtime과 Batch에서 동일 Decision Logic을 두 벌 구현하지 않는다.
- 문서와 코드가 충돌하면 **실제 구현 상태**와 **Target Contract**를 명확히 구분해 기술한다 (§6 차이표처럼).

> 상위 근거 원본(WHY/roadmap): Linear의 Data Architecture Principles / Architecture &
> Service Map / Engineering Roadmap. GitHub Issue는 PR·code 추적 mirror이며 기술 계약을
> 별도 복제하지 않는다.
