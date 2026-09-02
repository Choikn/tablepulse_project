# TABLEPULSE — Claude Code 컨텍스트

> 이 파일은 살아있는 문서입니다. 결정이 바뀌거나 새로 확정되면 직접 수정/추가하세요.
> 상세 근거는 `docs/data-platform-*.md` 4개 문서가 원본(source of truth)입니다 — 이 파일은 그 요약본입니다.

## 1. 프로젝트 한 줄 요약

음식점 주문·재고·발주 데이터를 수집·분석해서 품절 위험을 예측하고, 매장 관리자의
발주 의사결정을 지원하는 Human-in-the-loop 데이터 플랫폼. 완전 자동 발주는 하지 않음.

## 2. 책임 경계 (절대 흔들리면 안 되는 원칙)

```
PostgreSQL = 현재 운영 상태의 Source of Truth
Bronze     = 실제 수신 Event History + 공식 Analytical Replay Source
Silver     = Canonical Atomic Business History (event_id Dedup, Sequence validation)
Gold       = Store Manager용 집계·파생·예측 결과 (materialized, rebuild 가능)
```

- 어떤 계층도 Silver/Gold를 Operational Source of Truth로 만들지 않는다.
- Global ordering 요구하지 않음. Inventory stream 기준은 `(store_id, ingredient_id)`,
  PO stream 기준은 `purchase_order_id`.
- Historical과 Realtime은 하나의 Canonical Timeline (같은 Contract, 같은 Silver 모델).

## 3. 확정된 아키텍처

### 데이터 흐름 (정상 경로)

```
Backend(FastAPI) → PostgreSQL(Outbox 트랜잭션)
      ↓
Outbox Worker (FOR UPDATE SKIP LOCKED)
      ↓
Kinesis Data Streams (partition key = event_id)
      ↓
Amazon Data Firehose
   └─ Transform Lambda: 검증만 (JSON parse, 필수 필드, schema_version) — dedup 안 함
      ↓ (버퍼 60초 or size 도달 시 flush)
S3 Bronze (정상 / _invalid 분리)
      ↓
[Job#1: Bronze→Silver] — 엔진 미정, 아래 "미확정" 참고
      ↓
S3 Silver (Parquet 방향, append-only, event_id 기준 dedup)
      ↓
[Job#2: Silver→Gold] — EventBridge(체크포인트 스케줄) → Lambda → Athena
   INSERT OVERWRITE PARTITION (멱등), staging 테이블 검증 후 진짜 테이블로 복사 (WAP 패턴)
      ↓
S3 Gold (실행마다 새 row, 시계열 이력 보존)
```

### 실시간 경로 (별도, Silver를 직접 건드리지 않음)

```
Kinesis (동일 스트림 구독)
      ↓
Managed Service for Apache Flink (Broadcast State로 Recipe/BOM 참조)
      ↓ 재료 환산 + 윈도우 집계 (Silver는 절대 안 씀 — 중간 계산)
DynamoDB (서빙 캐시)
   - Flink가 쓰는 provisional 필드 (recent_consumption_rate_1h 등)
   - Job#2가 쓰는 confirmed 필드 (stockout_risk, recommended_order_quantity 등)
```

### Reconciliation (Self-healing)

```
EventBridge(5분 스케줄) → Lambda: 닫힌 5분 window의
   Bronze unique event count vs Flink raw event count 비교
   (sequence gap, reject count 포함)
        │
   PASS → 종료 / FAIL → Targeted Settlement (Athena + Lambda/Step Functions)
                          해당 store/ingredient/window만 재계산 → DynamoDB 보정
```

**⚠️ 창 오프셋 규칙 (중요, TRE-29 구현 시 반드시 반영)**: Firehose 버퍼가 60초라
S3 flush에 지연이 있음. Reconciliation 실행 주기(5분)는 그대로 두되, **"방금 닫힌
창"이 아니라 "한 텀 전에 닫힌 창"을 검사**해야 함 — 안 그러면 Bronze가 아직
S3에 덜 도착한 상태로 카운트를 세서 false positive FAIL이 뜸.

```
예: 09:05:00 실행 → 09:00~09:05 창이 아니라 08:55~09:00 창을 검사
    09:10:00 실행 → 09:05~09:10 창이 아니라 09:00~09:05 창을 검사
```

5분 여유는 60초 버퍼 지연을 감당하기에 충분한 안전마진.

### Historical Simulator

Kinesis를 거치지 않고 S3 Bronze에 **직접** 적재. 부트스트랩 스냅샷으로 PostgreSQL 최초
1회 초기화.

### 매장 운영

현재 매장 1개 기준. 운영자가 수동으로 오픈(10:00)/마감(22:00) 스크립트 실행 —
EventBridge 자동화 없음. RDS/Kinesis는 24/7 유지, FastAPI/Outbox Worker/Flink만
영업시간에만 가동.

### GenAI

Bedrock Agent 미사용. Router Lambda 패턴: 의도추출 LLM 호출 → PointLookup/AnalyticsQuery
직접 호출 → 응답포맷 LLM 호출 (고정 2회 LLM 호출).

### 오케스트레이션

**Airflow, Glue(ETL Job/Crawler) 제거 — 서버리스로 통일.** EventBridge + Step Functions +
Lambda + Athena 조합으로 대체.

## 4. Event Contract

`contracts/restaurant-contract/`에 Avro(`.avsc`)로 정의:
`order_created`, `inventory_consumed`, `purchase_order_created`, `inventory_received`.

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

## 5. Terraform 구조

```
infra/
├── bootstrap/        ← State S3 버킷만 생성 (완료됨, 손대지 않음)
├── modules/          ← 재사용 부품 (network, storage, database, streaming,
│                        compute, realtime, reconciliation, batch, observability)
└── stacks/           ← 실제 배포 단위, 각자 state 보유
    ├── foundation/        (VPC/Subnet/S3 Data Lake — 완료됨)
    ├── realtime/          (Kinesis/Firehose/Flink/DynamoDB — 내가 담당)
    └── application-batch/ (ECS/RDS/Lambda/StepFunctions/EventBridge — 타 팀원)
```

- State bucket 1개(`tablepulse-tfstate-<account-id>`), stack별 key로 분리. Data Lake
  버킷과는 별개.
- 리소스는 하나의 stack만 소유. 다른 stack에서 재생성 금지, `data source`로 조회
  (remote_state는 최후 수단).
- `backend.hcl` 안 씀 — 각 stack의 `backend.tf`에 직접 명시.
- VPC는 ECS↔RDS 연결에만 필수. Kinesis/Firehose/Flink는 VPC 없어도 시작 가능.

## 6. 현재 작업: TRE-24 (내 담당)

**목적**: 원본 이벤트의 durable replay 경로 구축.

**범위**: `infra/modules/streaming/` + `infra/stacks/realtime/`

```
Kinesis Data Streams (partition key: event_id)
      ↓
Firehose delivery stream
      ↓
Transform Lambda (검증만, business transform/dedup 금지)
      ↓
S3 Bronze bucket/prefix
```

**완료 기준**:
- Kinesis → Firehose buffering(60초) → Bronze S3 저장 확인
- 한 S3 object에 여러 event가 들어갈 수 있음 검증
- Bronze에서 `event_id` 기준 원본 이벤트 조회 가능 (수동 검증으로 충분 — S3
  다운로드 후 grep/S3 Select. Glue/Athena 조회 인프라는 Job#1 범위로 넘김)
- Transform Lambda가 실제 wire 포맷(JSON, Avro 아님) 기준으로 파싱/검증하는지 확인
- Firehose 단계에서 business transform/dedup 발생하지 않음 검증

**Terraform 작업**: `modules/streaming` 작성 → `stacks/realtime`에서 호출 → 로컬에서
직접 plan/apply 검증 → PR. Bronze S3는 `storage` module이 아직 없으니 일단
`streaming` module 또는 `realtime` stack에 직접 정의해도 됨 (나중에 리팩터링 가능).

**선행조건**: TRE-35(Bootstrap) 완료되어 있어야 함 (완료됨, state bucket 존재 확인).

## 7. 확정된 것 (Decided)

| 항목 | 결정 |
| --- | --- |
| 리전 | **서울(ap-northeast-2) 아님.** 정확한 리전값은 `stacks/*/terraform.tfvars` 실제 값으로 재확인 필요 (과거 ca-central-1 논의 있었음 — 코드 기준으로 통일할 것) |
| Bronze→Silver 저장 포맷 | Parquet 방향 |
| 오케스트레이션 | Airflow, Glue ETL 제거. EventBridge+StepFunctions+Lambda+Athena로 통일 |
| Silver→Gold (Job#2) | EventBridge → Lambda → Athena (INSERT OVERWRITE PARTITION, WAP 패턴) |
| 실시간 처리 | Kinesis → Managed Flink → DynamoDB (Silver 미접촉) |
| GenAI | Bedrock Agent 미사용, Router Lambda 패턴 (고정 2회 LLM 호출) |
| 매장 수 | 1개 (Map state 등 매장별 병렬 처리 불필요) |
| Event 계약 정의 | Avro (`.avsc`, contracts 패키지) — 스키마/검증 규칙 |
| 실제 Kinesis wire 포맷 | **JSON** (outbox_worker가 정규화해서 직렬화) — Avro 아님 |
| Firehose 버퍼 | 60초 (또는 size 도달 시, 더 빠른 쪽) |
| Dedup 기준 | `event_id` (Bronze에선 안 함, Silver에서 함) |

## 8. 미확정 / Open Questions

| 항목 | 상태 |
| --- | --- |
| Bronze→Silver(Job#1) 변환 엔진 | Lambda vs Athena — 미정 (TRE-24 범위엔 영향 없음) |
| Iceberg 채택 여부 | 미정. 문서 방향은 "자동 도입 안 함" 쪽에 가까움 (plain Parquet 우선 검토) |
| Glue Data Catalog 사용 여부 | 미정 (Athena가 Parquet 스캔하려면 메타스토어는 필요 — Glue Catalog가 유력하지만 확정 아님) |
| Kafka vs Kinesis | 실무 문서 기준 Kinesis로 이미 굳어진 것으로 보이나, 평가 문서엔 여전히 Open으로 표기 |
| Gold serving store | DynamoDB로 충분한지, 별도 서빙 DB 필요한지 — Store Manager concurrency 미정이라 보류 |
| Retention 기간 | Bronze/Silver/Gold 각각 보존 기간 미정 |
| Reference snapshot 버전 관리 방식 | 미정 |
| Stockout risk 계산식 / recommendation 알고리즘 | 미정 (M1 범위 밖) |

## 9. 참고 문서

- `docs/data-platform-logical-model.md` — Event Contract, Bronze/Silver/Gold 의미, Sequence/Replay
- `docs/data-platform-workload-requirements.md` — R1-R10 요구사항, Freshness/Volume 근거
- `docs/data-platform-architecture-evaluation.md` — Candidate A/B 비교, ADR 후보
- `docs/data-platform-canonical-schemas.md` — Silver/Gold 실제 컬럼 스키마
