# TABLEPULSE

> 실시간 재고 분석과 품절 위험 예측을 위한 외식업 데이터 플랫폼

TABLEPULSE는 음식점에서 발생하는 **주문, 메뉴 판매, 재료 소비, 재고 변화 데이터를 수집·분석하여 품절 위험을 사전에 파악하고 발주 의사결정을 지원하는 데이터 플랫폼**입니다.

단순히 현재 재고가 기준치보다 낮은지를 확인하는 것이 아니라,

* 현재 재고
* 과거 판매 패턴
* 최근 판매 속도
* 메뉴별 Recipe(BOM)
* 재료 소비량
* 공급 Lead Time

등을 함께 활용하여 **어떤 재료가 언제 부족해질 가능성이 있는지** 분석하는 것을 목표로 합니다.

---

## 문제 정의

일반적인 재고 관리에서는 다음과 같은 고정 기준을 사용할 수 있습니다.

```text
현재 재고 < Reorder Point
        ↓
      발주
```

하지만 음식점의 수요는 항상 일정하지 않습니다.

```text
요일
시간대
계절
매장 특성
최근 판매 추세
특정 이벤트
```

등에 따라 판매량이 달라질 수 있기 때문에 단순한 재고 기준만으로는 미래의 품절 위험을 충분히 설명하기 어렵습니다.

TABLEPULSE는 주문과 재고 데이터를 연결하여 다음과 같은 질문에 답하는 것을 목표로 합니다.

```text
지금 어떤 재료가 얼마나 남아 있는가?

최근 어떤 메뉴가 빠르게 판매되고 있는가?

이 판매 속도가 계속된다면
어떤 재료가 먼저 부족해지는가?

예상 소진 시점은 언제인가?

공급 Lead Time을 고려하면
언제, 얼마나 발주하는 것이 적절한가?
```

---

## 핵심 사용자

### Store Manager

매장 관리자는 자신의 매장 운영 상태를 확인하고 실제 발주 여부를 결정합니다.

TABLEPULSE는 다음과 같은 정보를 제공하는 것을 목표로 합니다.

```text
현재 재고
최근 메뉴 판매 추세
재료 소비 속도
예상 수요
예상 재고 소진 시점
Stockout Risk
권장 발주 시점
권장 발주량
```

발주는 시스템이 자동으로 실행하지 않습니다.

```text
Stockout Analysis
        ↓
Reorder Recommendation
        ↓
   Store Manager
   ├─ 승인
   ├─ 수정
   └─ 거절
        ↓
  Purchase Order
```

즉, TABLEPULSE는 **의사결정을 대신하는 시스템이 아니라 의사결정을 지원하는 시스템**을 지향합니다.

### HQ Manager

본사 관리자는 여러 매장의 데이터를 통합하여 매장·지역·메뉴·재료 수준의 수요와 위험을 파악할 수 있습니다.

예를 들어 다음과 같은 정보를 제공할 수 있습니다.

```text
지역 / 매장별 판매 추세
메뉴별 수요 변화
재료별 소비량 변화
매장별 Stockout Risk
지역별 Stockout Risk
재료별 예상 수요
매장 간 비교
```

본사 관점의 기능은 Store Manager 기능보다 후순위로 확장합니다.

---

## 데이터가 만들어지는 과정

실제 음식점의 장기간 Historical Data를 확보하기 어렵기 때문에 TABLEPULSE는 **Historical Simulator**를 사용합니다.

Simulator는 단순히 랜덤 주문을 생성하는 것이 아니라 가상의 음식점을 일정 기간 운영하여 과거 데이터를 생성합니다.

```text
Store
  ↓
시간 / 요일 / 매장 특성 / 수요 변화
  ↓
Order
  ↓
Menu
  ↓
Recipe / BOM
  ↓
Ingredient Consumption
  ↓
Inventory
```

Historical Simulator 내부에서는 현실적인 과거 데이터를 생성하기 위해 발주와 입고 역시 Simulation Rule에 따라 발생할 수 있습니다.

이는 실제 TABLEPULSE 제품이 자동 발주를 수행한다는 의미가 아닙니다.

실제 운영 환경에서는 **발주 추천 → 관리자 확인 → 승인·수정·거절**의 Human-in-the-loop 구조를 사용합니다.

---

## 전체 시스템 구조

TABLEPULSE는 크게 네 영역으로 구성됩니다.

```text
┌─────────────────────────────┐
│     Historical Simulator    │
│                             │
│ Historical Events           │
│ Initial Operational State   │
└──────────────┬──────────────┘
               │
               ▼
┌─────────────────────────────┐
│     Operational Backend     │
│                             │
│ FastAPI                     │
│ PostgreSQL                  │
│ Transactional Outbox        │
│ Outbox Worker               │
└──────────────┬──────────────┘
               │
               ▼
          EventPublisher
               │
               ▼
┌─────────────────────────────┐
│        Data Platform        │
│                             │
│ Bronze                      │
│   ↓                         │
│ Silver                      │
│   ↓                         │
│ Gold                        │
└──────────────┬──────────────┘
               │
               ▼
┌─────────────────────────────┐
│    Stockout Intelligence    │
│                             │
│ Expected Demand             │
│ Expected Inventory          │
│ Stockout Risk               │
│ Reorder Recommendation      │
└──────────────┬──────────────┘
               │
               ▼
         Store Manager
```

Data Platform 이후의 구체적인 물리 아키텍처와 기술은 현재 설계 단계이며, 요구사항을 먼저 확정한 후 결정합니다.

---

## Historical + Realtime

TABLEPULSE의 분석 데이터는 크게 두 가지 경로에서 발생합니다.

```text
Historical Simulator
        │
        │ Historical Events
        ▼
   Data Platform
        ▲
        │ Realtime Events
        │
Operational Backend
        ▲
        │ Menu 조회 / Order API
        │
Realtime Producer
```

Historical Data는 과거의 판매 및 재고 패턴을 학습하고 분석하기 위해 사용합니다.

Realtime Data는 현재 판매 속도와 재고 변화를 반영하기 위해 사용합니다.

Realtime Producer는 현재 시각·요일·메뉴 선호도를 이용해 customer traffic을
만들지만 operational state를 소유하지 않습니다. 판매 가능한 메뉴와 주문 처리는
Backend API에 위임하고, Realtime Event는 Backend transaction/outbox에서 생성됩니다.

두 데이터는 Data Platform에서 동일한 비즈니스 의미로 연결되어 이후 수요 및 품절 위험 분석에 활용됩니다.

---

## Data Platform

Data Platform은 Bronze → Silver → Gold 구조를 기준으로 설계합니다. 최신 기술 Source of
Truth는 [`docs/data-platform-logical-model.md`](docs/data-platform-logical-model.md)와
[`docs/data-platform-architecture-evaluation.md`](docs/data-platform-architecture-evaluation.md)입니다.

### Bronze

**다시 처리할 수 있는 원본 Event를 보존합니다.**

```text
Historical Events ─┐
                   ├→ Bronze
Realtime Events ───┘
```

원본 Event와 Schema Version, Event 발생 시각, 데이터 출처 등의 정보를 보존하여 이후 Replay가 가능하도록 합니다.

### Silver

**원본 Event를 신뢰할 수 있는 비즈니스 사실로 변환합니다.**

```text
Store
  ↓
Order
  ↓
Menu
  ↓
Recipe / BOM
  ↓
Ingredient Consumption
  ↓
Inventory Movement
```

Historical과 Realtime Event의 의미를 통합하고 중복 제거, 타입 정규화, 비즈니스 관계 연결 등을 담당합니다.

### Gold

**실제 사용자의 질문에 바로 사용할 수 있는 데이터를 제공합니다.**

예를 들어 Store Manager에게는 다음과 같은 데이터가 필요할 수 있습니다.

```text
Current Inventory
Recent Menu Sales
Ingredient Consumption Rate
Expected Inventory
Stockout Risk
Reorder Recommendation
```

Gold는 최근 메뉴 판매, 재료 소비 속도, inventory projection, Stockout Risk, reorder
recommendation을 위한 Dataset을 사용합니다. Realtime serving projection과 periodic
authoritative Gold의 freshness/recovery 책임은 Architecture 문서에서 구분합니다.

---

## Operational Data와 Analytical Data

TABLEPULSE에서는 운영 데이터와 분석 데이터의 책임을 명확하게 분리합니다.

```text
PostgreSQL
│
├─ 현재 주문
├─ 현재 재고
├─ 현재 발주 상태
└─ Operational Source of Truth


Data Platform
│
├─ Event History
├─ Historical Analysis
├─ Demand Analysis
├─ Stockout Analysis
└─ Analytical Data
```

현재 재고와 같은 실제 운영 상태의 Source of Truth는 PostgreSQL입니다.

Data Platform은 PostgreSQL을 대체하는 시스템이 아니라 **과거와 실시간 Event를 이용하여 분석과 미래 상태 추정을 수행하는 시스템**입니다.

---

## Event Contract

현재 주요 Event는 다음과 같습니다.

```text
order_created
inventory_consumed
purchase_order_created
inventory_received
```

공통 Event Envelope는 다음 정보를 포함합니다.

```text
schema_version
event_id
event_type
domain
occurred_at
run_id
data
```

Historical Simulator와 Operational Backend에서 발생한 Event는 동일한 Event Contract를 기준으로 Data Platform에 전달됩니다.

## Historical Snapshot으로 로컬 Backend bootstrap

Historical run은 분석용 `events.jsonl`과 Backend PostgreSQL 초기 상태용 `snapshot.json`을 함께
생성합니다. Compose 기본 실행은 `backend/examples/snapshot.json`을 사용하므로, 생성한 Historical
run을 사용하려면 다음처럼 Snapshot 경로를 명시합니다.

```bash
HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
docker compose up --build -d
```

PostgreSQL bootstrap은 한 database volume에 한 번만 적용됩니다. 이미 다른 Snapshot으로 실행한
로컬 환경에서 run을 바꾸려면 먼저 아래 명령으로 volume을 초기화한 뒤 다시 실행해야 합니다.
이 명령은 로컬 Compose PostgreSQL 데이터를 삭제합니다.

```bash
docker compose down -v

HISTORICAL_SNAPSHOT_PATH=./generator/output/historical/<run_id>/snapshot.json \
docker compose up --build -d
```

Historical Event History 전체를 PostgreSQL에 replay하지 않습니다. `events.jsonl`은 Bronze/Silver/Gold
분석 경로의 입력이고, `snapshot.json`만 현재 Operational State bootstrap에 사용합니다.

---

## 현재 구현 상태

### 완료

**Historical Simulator**

* Master Data 및 초기 운영 상태 생성
* Historical Event Simulation
* 주문 및 메뉴 수요 Simulation
* Recipe/BOM 기반 재료 소비
* 재고 변화
* Simulation용 발주 및 입고
* Event Contract 기반 Event 생성

**Operational Backend**

* FastAPI 기반 API
* PostgreSQL Operational Database
* Historical Snapshot Bootstrap
* 주문 Transaction
* 재고 차감
* 입고 처리
* Inventory Movement 기록
* Transactional Outbox
* Outbox Worker
* EventPublisher
* 주문 Idempotency 처리
* Docker Compose 기반 Local E2E 환경

### 진행 중

**Data Platform Architecture**

현재 다음 순서로 설계하고 있습니다.

```text
Stakeholder
    ↓
Decision / Question
    ↓
Required Data
    ↓
Gold
    ↓
Silver
    ↓
Bronze
    ↓
Realtime / Batch
    ↓
Physical Architecture
    ↓
Technology Selection
```

특정 기술을 먼저 선택하지 않고 필요한 데이터와 처리 요구사항을 먼저 확정하는 것을 원칙으로 합니다.

### 이후 단계

```text
Data Platform Architecture
        ↓
Data Platform MVP
        ↓
Stockout Intelligence MVP
```

---

## 프로젝트 범위

TABLEPULSE는 범용 ERP 또는 WMS를 만드는 프로젝트가 아닙니다.

프로젝트의 핵심 범위는 다음과 같습니다.

```text
Restaurant Operational Data
        ↓
Data Platform
        ↓
Demand / Inventory Analysis
        ↓
Stockout Intelligence
        ↓
Human Decision Support
```

따라서 재고 실사, 폐기·유통기한 관리, 매장 간 재고 이동, 공급업체 정산, 범용 발주 승인 시스템 등은 현재 핵심 범위에 포함하지 않습니다.

---

## 핵심 원칙

> **운영 시스템은 현재의 사실을 책임지고, 데이터 플랫폼은 과거의 사실을 신뢰할 수 있게 만들며, Intelligence Layer는 미래의 의사결정을 지원한다.**

```text
PostgreSQL
→ What is true now?

Bronze / Silver
→ What happened?

Gold
→ What does the data tell us?

Stockout Intelligence
→ What is likely to happen next?

Human
→ What should we actually do?
```
