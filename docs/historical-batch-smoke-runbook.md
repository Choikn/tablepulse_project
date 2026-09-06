# TABLEPULSE Historical Batch Smoke Runbook

## 목적

Historical Generator의 한 `run_id`를 대상으로:

```text
events.jsonl
→ Historical Bronze
→ Silver Facts
→ Reference Join
→ Store / Area / Cohort Gold Baseline
```

을 작은 단위로 검증한다.

이 Smoke는 Realtime Kinesis/Flink 완료 여부와 독립적으로 Batch Data Contract를 검증하기 위한 경로다.

## 1. Historical Run 입력

```text
generator/output/historical/<run_id>/
├── events.jsonl
└── snapshot.json
```

`events.jsonl`은 여러 Event Type과 날짜가 섞인 Canonical Event History다.

`snapshot.json`은 동일 Run 종료 시점의 Operational Bootstrap State이며 Batch Fact 입력이 아니다.

## 2. Historical Bronze 업로드

실행:

```bash
cd generator

uv run python -m scripts.upload_historical_run \
  --run-id <run_id> \
  --bucket <lake-bucket>
```

현재 uploader 구현은 streaming read + bounded chunk 방식으로 다음 경로에 적재한다.

```text
bronze/historical/
run_id=<run_id>/
event_type=<event_type>/
year=YYYY/month=MM/day=DD/
part-*.jsonl
```

모든 Event에는 upload 시점의 `ingested_at`이 추가된다.

완료 marker:

```text
bronze/historical/run_id=<run_id>/_SUCCESS
```

Snapshot:

```text
bootstrap-snapshots/run_id=<run_id>/snapshot.json
```

같은 `run_id`가 이미 존재하면 기본적으로 overwrite하지 않는다.

## 3. Bronze 확인

최소 확인:

```text
_SUCCESS 존재
Event Type별 object 존재
Event의 run_id 일치
source = historical-generator
ingested_at 존재
occurred_at 보존
```

Bronze에서 `event_id` dedup을 수행하지 않는다.

## 4. Bronze → Silver Smoke

현재 Silver ETL은 `historical_run` 입력 모드로 완료된 Historical run 하나를
명시적으로 처리한다. `_SUCCESS` marker가 없으면 Lambda가 실행을 거부한다.

```json
{
  "input_mode": "historical_run",
  "historical_run_id": "<run_id>",
  "processing_run_id": "historical-smoke-<date>-01"
}
```

`processing_run_id`는 Smoke/Replay 실행 lineage다. 동일 값을 사용해 같은 run을
재실행하면 Fact row가 중복 생성되지 않아야 한다.

### 실행 명령

Historical Silver ETL은 `application-batch` Stack의 Express Step Functions로
실행한다. 아래 명령은 Terraform output에서 현재 State Machine ARN을 읽으므로
ARN을 문서나 shell history에 고정하지 않는다.

```bash
aws stepfunctions start-sync-execution \
  --state-machine-arn "$(terraform -chdir=infra/stacks/application-batch output -raw silver_batch_state_machine_arn)" \
  --input '{
    "input_mode": "historical_run",
    "historical_run_id": "<run_id>",
    "processing_run_id": "historical-smoke-YYYYMMDD-01"
  }'
```

예를 들어 현재 검증한 `20260801-34` run은
`processing_run_id=historical-smoke-20260905-01`로 처리됐다. Lambda 직접 호출도
가능하지만, 팀의 수동 Smoke/Replay는 Step Functions 경로를 사용해 execution
lineage를 함께 남기는 것을 기본으로 한다.

### 재실행과 데이터 변경 정책

다음 경우를 구분한다.

| 상황 | 현재 지원하는 처리 | `processing_run_id` |
| --- | --- | --- |
| 같은 Bronze run의 idempotency 확인 | 같은 `historical_run_id`를 다시 실행한다. Fact Grain key upsert로 duplicate row를 만들지 않는다. | 같은 값 사용 |
| ETL 코드 수정 후 같은 Bronze를 다시 해석 | 같은 `historical_run_id`를 다시 실행한다. 동일 Fact key의 값은 upsert 대상이 된다. | 새 값 사용 |
| Generator/Event 원본 자체가 달라짐 | 기존 Historical prefix를 overwrite하지 않고 **새 `run_id`**로 생성·upload 후 처리한다. | 새 값 사용 |

Historical uploader는 publish 완료된 `run_id`의 overwrite를 기본적으로 거부한다.
따라서 이미 publish한 run을 수정된 원본으로 조용히 바꾸면 안 된다. 새 run은
별도 lineage다.

원본 Event 삭제, transform 수정 또는 새 Historical run으로의 교체는 일반
`historical_run` upsert가 아니라 **Historical subset rebuild**를 사용한다.
이 rebuild는 Silver 전체를 read+union+overwrite하지 않는다.

```text
Immutable Historical Bronze
→ candidate Parquet build (S3)
→ validation
→ source=historical-generator AND run_id=<replace_historical_run_id>
  subset만 Iceberg transaction에서 DELETE + add_files
→ 5개 Fact 검증
→ GoldReady
```

Candidate는 다음 실행 artifact다. 소비자나 Gold가 candidate를 직접 읽지 않는다.

```text
silver/<fact>/data/rebuild/<processing_run_id>/...
system/batch-artifacts/silver-rebuild/<processing_run_id>/manifest.json
```

동일 Fact table에서 subset delete와 검증된 candidate file 등록은 **하나의
Iceberg transaction**으로 commit한다. `DELETE` 후 별도의 `APPEND` commit을
만들지 않는다. 성공한 candidate Parquet은 해당 Fact의 정상 Iceberg data file이므로
삭제하지 않는다. 실패한 candidate만 orphan cleanup 대상이다.

### Historical subset rebuild 실행

Rebuild는 Express batch가 아니라 Standard Step Functions를 사용한다. Historical
candidate build가 5분을 넘을 수 있기 때문이다.

```bash
aws stepfunctions start-execution \
  --state-machine-arn "$(terraform -chdir=infra/stacks/application-batch output -raw historical_silver_rebuild_state_machine_arn)" \
  --input '{
    "input_mode": "historical_rebuild",
    "historical_run_id": "<candidate_bronze_run_id>",
    "replace_historical_run_id": "<current_silver_historical_run_id>",
    "processing_run_id": "historical-rebuild-YYYYMMDD-01",
    "transform_version": "<git-sha-or-transform-version>"
  }'
```

같은 Bronze run을 transform 수정 후 다시 처리할 때는 두 run id가 같을 수 있다.

```text
historical_run_id = 20260801-34
replace_historical_run_id = 20260801-34
```

manifest에는 candidate count, validation result, 각 Fact의 before/after Iceberg
snapshot, publish/rollback 상태가 남는다. 이는 logical `release_id`가 아니라
한 번의 batch execution/recovery artifact다.

5개 Iceberg table은 multi-table atomic commit을 제공하지 않는다. 따라서 workflow는
Gold를 모든 Fact publish와 verify 뒤에만 허용한다. 중간 publish 실패 시 이미
publish한 Fact는 각각의 publish 직전 snapshot으로 reverse rollback한다. 단, 그
Fact에 rebuild commit 뒤 Backend 등 다른 writer가 commit했다면 snapshot rollback은
그 새 row를 지울 수 있으므로 **rollback을 거부하고 FAILED/gated 상태로 남긴다.**
그 경우 manifest를 기준으로 targeted subset compensation을 수행한다.

Historical candidate build는 Event 한 건 → Fact별 bounded buffer → Parquet flush
방식을 사용한다. 전체 Fact를 Lambda list/Arrow table에 materialize하지 않는다.
기존 full replay 실측은 약 543초, 1GB Lambda에서 약 843MB였으므로 rebuild Lambda
timeout은 900초로 두고 candidate build의 runtime/memory를 계속 관측한다.

대상 mapping:

```text
order_created
├─→ fact_order
└─→ fact_order_item N

inventory_consumed
└─→ fact_inventory_movement

purchase_order_created
└─→ fact_purchase_order

inventory_received
├─→ fact_receipt
└─→ fact_inventory_movement
```

최소 검증:

- `event_id` 기반 idempotency
- Order Item fan-out
- Receipt dual mapping
- Consumption delta 음수 / Receipt delta 양수
- Decimal precision
- `inventory_sequence` 보존
- Event lineage 보존
- 같은 `run_id` 재실행 시 duplicate Fact 미생성

정확한 Fact 구조는 [`data-processing/02-bronze-to-silver.md`](data-processing/02-bronze-to-silver.md)를 따른다.

## 5. Reference Snapshot 준비

Gold는 Silver Fact만으로 Area/Cohort를 계산할 수 없으므로 분석에 필요한 Master Data Snapshot을 준비한다.

```text
PostgreSQL Master
→ Reference Snapshot
→ S3 Reference
```

MVP Historical 기간에는 Master가 변하지 않는다고 가정한다.

TRE-45 smoke는 Gold 계산에 필요한 최소 Master만 PostgreSQL에서 읽는다.

```text
Store
- store_id
- area_id
- store_size
- seat_count
- opened_at
- is_active

Area
- area_id
- commercial_type
```

실행 예시:

```bash
cd <repository-root>

export DATABASE_URL='postgresql+psycopg://...'

uv run --project backend python backend/scripts/export_reference_snapshot.py \
  --bucket <lake-bucket> \
  --snapshot-id tre45-<yyyymmdd-hhmm> \
  --region <aws-region>
```

Smoke Reference는 작은 Master dataset이므로 별도 `pyarrow` dependency를 Backend에 추가하지 않고 JSONL로 저장한다.

```text
reference/snapshot_id=<snapshot-id>/
├── store/data.jsonl
├── area/data.jsonl
└── manifest.json
```

Gold 결과는 Athena CTAS에서 Parquet으로 저장된다. Reference JSONL 선택은 TRE-45 one-shot smoke의 단순화이며 향후 TRE-31에서 Reference 규모가 커지면 Parquet materializer로 교체할 수 있다.

`bootstrap-snapshots/`는 Operational Bootstrap State이므로 Gold Reference로 사용하지 않는다.

## 6. Silver → Gold Baseline Smoke

입력 Silver는 반드시 선택한 Historical lineage만 사용한다.

```text
source = historical-generator
AND run_id = <historical-run-id>
```

Backend source row를 Historical baseline에 섞지 않는다.

Ingredient 입력:

```text
fact_inventory_movement
WHERE movement_type = CONSUMPTION
```

Menu 입력:

```text
fact_order_item
```

출력:

```text
store_ingredient_consumption_baseline
area_ingredient_consumption_baseline
cohort_ingredient_consumption_baseline
store_menu_sales_baseline
area_menu_sales_baseline
cohort_menu_sales_baseline
```

Grain:

```text
Store
= store_id + entity_id + day_of_week + hour_of_day

Area
= area_id + entity_id + day_of_week + hour_of_day

Cohort
= commercial_type + store_size_bucket + seat_count_bucket
  + entity_id + day_of_week + hour_of_day
```

`entity_id`는 Ingredient dataset에서는 `ingredient_id`, Menu dataset에서는 `menu_id`다.

### baseline_rate

TRE-45에서 Decision contract가 읽는 canonical metric은 `baseline_rate` 하나다.

```text
Ingredient baseline_rate
= 해당 요일/시간대의 평균 시간당 Ingredient 소비량

Menu baseline_rate
= 해당 요일/시간대의 평균 시간당 Menu 판매수량
```

Event row에 직접 `AVG(quantity)`를 적용하지 않는다. 먼저 Store + Entity + Business Date + Hour 단위로 수량을 합산하고, Historical 기간의 날짜/시간 frame을 만든 뒤 활동이 없었던 시간은 0으로 채워 평균한다.

Store가 개점하기 전 날짜는 sample에 포함하지 않는다.

Area/Cohort baseline은 target Store의 cold-start fallback에 사용할 rate이므로 Area 전체 총량이 아니라 같은 Area/Cohort에 속한 **Store-hour observation의 평균 rate**로 계산한다. 따라서 Store 수가 많은 Area가 단순히 총량 때문에 큰 baseline을 갖지 않는다.

Cohort v1:

```text
commercial_type
+ store_size_bucket
+ seat_count_bucket
```

`store_size_bucket`은 현재 Master의 categorical `store_size`를 그대로 사용한다.

`seat_count_bucket`:

```text
0-20  → 00_20
21-40 → 21_40
41-60 → 41_60
61+   → 61_plus
```

최소 provenance:

```text
baseline_sample_days
baseline_observation_count
baseline_updated_at
processing_run_id
```

### 실행

현재 `application-batch` stack output에서 lake bucket / Glue database / Athena WorkGroup을 확인한다.

그 뒤:

```bash
cd <repository-root>

uv run --project backend python backend/scripts/run_tre45_gold_smoke.py \
  --database <glue-database> \
  --workgroup <athena-workgroup> \
  --bucket <lake-bucket> \
  --historical-run-id <historical-run-id> \
  --processing-run-id tre45-<yyyymmdd-hhmm> \
  --reference-snapshot-id <snapshot-id> \
  --region <aws-region>
```

예를 들어 기존 Historical run `20260801-34`를 smoke 대상으로 사용할 수 있다면 `--historical-run-id 20260801-34`를 전달한다.

Runner는 다음 순서로 실행한다.

```text
Reference external table 등록
→ Historical Fact의 Reference coverage 검증
→ 6개 Gold current dataset 생성
→ metric/grain validation
→ ops/gold-smoke manifest 기록
```

결과 Parquet:

```text
gold/<dataset>/current/
```

Evidence:

```text
ops/gold-smoke/processing_run_id=<processing-run-id>/manifest.json
```

### TRE-45 smoke idempotency 경계

TRE-45는 아직 production Gold publisher가 아니다. 현재 Gold consumer가 없는 수동 smoke라는 전제에서 같은 dataset의 Glue table을 drop하고 `gold/<dataset>/current/` prefix를 비운 뒤 CTAS로 다시 만든다.

따라서 같은 input을 재실행해 append 중복이 생기지는 않지만, 이 방식은 production atomic publish contract가 아니다. TRE-31에서 정식 periodic Gold를 구현할 때 Iceberg snapshot/transaction 또는 동등한 safe publish 전략을 별도로 확정한다.

로컬에서 runner를 실행하는 AWS principal에는 최소한 다음 권한이 필요하다.

```text
S3 reference/silver read
S3 gold/ops/Athena result read-write
Glue table read-write
Athena WorkGroup query 실행
```

Terraform의 batch execution policy에도 `reference/*` 접근을 포함시켜 향후 batch compute가 동일 경로를 재사용할 수 있게 한다.

정확한 Gold 의미는 [`data-processing/03-reference-and-gold.md`](data-processing/03-reference-and-gold.md)를 따른다.

## 7. Cold Start 후보 확인

Smoke 결과로 다음 후보가 실제 조회 가능한지 확인한다.

```text
STORE
→ AREA
→ COHORT
→ REALTIME_ONLY
```

Smoke 단계에서는 Decision Service 전체를 구현하지 않는다. 각 Grain의 Baseline Row와 sample metadata가 생성되는지만 검증한다.

현재 repository seed는 Store 2개가 모두 `AREA-001`에 속한다. 실제 배포 Master도 같은 topology라면 `AREA 없음 → 동일 COHORT 존재`인 Case C를 실제 Store 기준으로 만들 수 없다. 이 경우 synthetic Master를 몰래 추가하지 않고 다음 중 하나로 evidence를 남긴다.

1. Cohort baseline row 자체가 정상 생성/조회되는 것을 검증하고 Case C topology 부재를 기록한다.
2. 실제 Master에 두 번째 Area의 peer Store가 추가된 뒤 Case C를 재검증한다.

Resolver 선택 로직 자체는 TRE-39 책임이다.

## 8. 정식 Batch로 승격

Smoke에서 검증한 SQL/transform을 정식 Batch에서 재사용한다.

```text
EventBridge Scheduler
→ Step Functions
→ Lambda Controller
→ Athena
→ Silver Iceberg
→ Gold Baseline
```

Periodic Batch가 최종 현재 Stockout Risk를 저장하지 않는다.

최종 Decision은:

```text
DynamoDB Realtime State
+ Gold Baseline
+ PostgreSQL Current Data
→ Decision Service
```

에서 계산한다.

5분 Reconciliation/Settlement는 이 Historical Batch Smoke와 다른 경로이며 [`data-processing/04-realtime-processing.md`](data-processing/04-realtime-processing.md)를 따른다.
