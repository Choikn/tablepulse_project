# TABLEPULSE Demo Operator Playbook

이 문서는 `ca-central-1`의 TABLEPULSE dev/demo 환경을 위한 발표 절차다. AWS CLI
credential과 `curl`, `jq`가 설정된 repo root에서 실행한다. 모든 mutation은 Backend
API와 Outbox/Kinesis/Flink 정상 경로를 사용한다. DynamoDB/RDS를 직접 수정하지 않는다.

현재 Decision serving 경로는 다음과 같다.

```text
GET /api/decision
→ existing API Gateway (tablepulse-dev-store-api)
→ tablepulse-dev-store-decision Lambda
→ DynamoDB realtime + Gold baseline
→ TRE-39 Decision Core
```

Dashboard Lambda도 같은 DynamoDB materialization과 Decision Core adapter를 사용한다.
요청 시 Athena 또는 internal Backend Decision API를 호출하지 않는다.

## STEP 0 — 열어둘 화면

- Dashboard: <https://d2vhgkn5awwm03.cloudfront.net/>
- Kinesis: AWS Console → `ca-central-1` → Data Streams →
  `tablepulse-restaurant-events` → Monitoring → `IncomingRecords`, `IncomingBytes`
- Flink: AWS Console → Managed Service for Apache Flink → `tablepulse-realtime`
- Replenishment/Backend logs: CloudWatch → `/ecs/tablepulse-dev/backend-api`, prefix
  `ecs/backend-api/`
- Producer logs: CloudWatch → `/ecs/tablepulse-dev/realtime-producer`, prefix
  `ecs/realtime-producer/`

초기 상태를 출력한다.

```bash
./scripts/demo-status.sh
```

기대: Backend/Outbox `1/1`, 상시 Producer `0/0`, Kinesis `ACTIVE`, Flink
`RUNNING`, CloudFront `200`, Decision `TRE-39_DECISION_CORE`.

## STEP 1 — Dashboard baseline

Dashboard를 새로고침하고 다음 값을 메모한다.

- Inventory `STORE-001 / ING-001`: `current_quantity`, risk, 추천 발주량
- Sales: 오늘 주문 수, 오늘 매출, 최근 5분 주문 수
- Menu `MENU-001`: 판매 수량, 주문 수, 매출
- Decision: `baseline_source`, `forecast_method`, `stockout_risk`

터미널의 `demo-status.sh`에는 원본 DynamoDB 필드도 표시된다.

- Inventory: `current_quantity_projection`, `last_applied_sequence`,
  `last_receipt_at`, settlement provenance
- Sales: `today_order_count`, `today_sales_amount`, `recent_order_count_5m`
- Menu: `today_quantity_sold`, `today_order_count`, `today_sales_amount`

## STEP 2 — Demo PO와 Receipt

고유 run id를 만들고 VPC 내부의 종료형 ECS task로 기존 demo API를 호출한다.

```bash
export TABLEPULSE_DEMO_RUN_ID="demo-final-$(date -u +%Y%m%dT%H%M%SZ)"
./scripts/demo-replenish.sh "$TABLEPULSE_DEMO_RUN_ID"
```

이 명령은 다음 실제 값을 사용한다.

```text
cluster: tablepulse-dev-application
task definition: tablepulse-dev-backend-api
container: backend-api
subnets: subnet-0d5d39722234544e0, subnet-045980449747c1504
security group: sg-0d3a84169c8f9e559
assignPublicIp: ENABLED
Backend: http://internal-tablepulse-dev-backend-1092448782.ca-central-1.elb.amazonaws.com
```

wrapper는 같은 idempotency key로 두 pass를 실행한다. 기존 reorder-policy pending
PO가 있으면 첫 pass가 이를 receipt하고 두 번째 pass가 고유 `DEMO-*` PO를 만든다.
pending PO가 없으면 첫 pass가 `DEMO-*` PO를 만들고 두 번째 pass는 같은 row를
읽기만 한다.

기대 출력: 생성된 `DEMO-*` PO, `RECEIVED` receipt, `PASS`. Receipt event가
Outbox → Kinesis → Flink를 통과하면 Dashboard inventory와 `last_receipt_at`이
변한다. 동일 run id 재실행은 Backend의 idempotency contract를 따른다.

## STEP 3 — Customer Order

영업시간과 무관하게 `START_AT=2026-09-08T12:00:00+09:00` 및 가속 clock을
사용하는 bounded one-off producer를 실행한다.

```bash
./scripts/demo-orders.sh "$TABLEPULSE_DEMO_RUN_ID"
```

기대 출력:

```text
ORDER_201=... POST /stores/STORE-001/orders ... 201 Created
PASS: Backend order and downstream dashboard projection advanced
TODAY_ORDER_COUNT=<before>-><after>
```

스크립트는 주문 201을 확인하면 task를 중지한다. ECS Service의 Terraform desired
count는 처음부터 끝까지 `0`이며 drift가 생기지 않는다.

## STEP 4 — Kinesis

Kinesis 화면의 period를 1분으로 두고 새로고침한다. `IncomingRecords`와
`IncomingBytes`가 PO/Receipt 및 주문 시점에 증가하는지 확인한다. Metric 게시에는
수 분 지연이 있을 수 있다.

## STEP 5 — Flink

`tablepulse-realtime`이 `RUNNING`인지 확인한다. Full restart/failure가 증가하지
않아야 한다. 실제 처리는 STEP 3의 Dashboard/DynamoDB projection 증가로 확인한다.

## STEP 6 — Dashboard 새로고침

```bash
./scripts/demo-status.sh
```

Before → After에서 확인할 값:

- Receipt: inventory 증가 및 `last_receipt_at` 변경
- Order: inventory 감소, `last_applied_sequence` 증가
- Sales: `today_order_count`, `today_sales_amount` 증가
- Menu: 주문된 메뉴의 판매 수량/주문 수/매출 증가

## STEP 7 — Decision

다음 명령은 발표 UI와 동일한 API Gateway의 저지연 Decision Lambda를 호출한다.

```bash
curl -fsS 'https://hrz0tl7gn6.execute-api.ca-central-1.amazonaws.com/api/decision?store_id=STORE-001' | jq '.items[] | select(.ingredient_id == "ING-001") | {current_quantity,baseline_source,forecast_method,stockout_risk,recommended_quantity}'
```

`current_quantity`가 Dashboard/DynamoDB projection과 일치하고, 재고 변화에 따라
risk/recommendation이 다시 계산되는지 확인한다.

## STEP 8 — Cleanup

별도 scale-down 명령은 필요 없다. `demo-orders.sh`가 one-off producer를 중지하며
Terraform producer desired count는 계속 `0`이다. 종료 상태와 전체 health를 확인한다.

```bash
./scripts/demo-status.sh
```

## 발표 실패 시 한 줄 대응

- PO/Receipt 실패: 출력된 Backend log stream의 마지막 오류를 확인하고 같은 run id로 재실행한다.
- Producer가 주문을 안 만듦: 메뉴 재고 반영을 1분 기다린 뒤 `demo-replenish.sh`와 `demo-orders.sh`를 같은 run id로 재실행한다.
- Kinesis record가 안 증가: Outbox가 `1/1`인지 `demo-status.sh`로 확인하고 CloudWatch metric을 2분 뒤 새로고침한다.
- Dashboard 갱신이 늦음: Flink가 `RUNNING`인지 확인하고 5초 간격으로 최대 3분 새로고침한다.
- Decision 응답 실패: `/aws/lambda/tablepulse-dev-store-decision` 최신 로그와 `/api/decision` HTTP 상태를 확인한다.

## Last dry run

2026-09-08에 이 문서의 wrapper를 `demo-playbook-20260908T042500Z`로 검증했다.

```text
Demo PO: 3 created, 3 received, idempotent second pass
Customer orders: STORE-001 HTTP 201, dashboard count 226 → 234
Kinesis: 6 records for PO/receipt minute, 47 records for order minute
Flink: tablepulse-realtime RUNNING, version 18
ING-001: last_applied_sequence 1124 → 1132
Settlement: sequence 1011 / quantity 24800 / version 1 / settled preserved
MENU-001: quantity 136 → 144, orders 109 → 116
Sales: 4,198,500 → 4,350,900
Decision: HTTP 200, TRE-39_DECISION_CORE, STORE/baseline_blend
Cleanup: all one-off tasks STOPPED; producer service 0/0
Terraform: No changes
```
