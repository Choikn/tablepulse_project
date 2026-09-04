# TABLEPULSE Realtime (Flink) 스모크 테스트

**대상**: TRE-25 — Managed Flink Realtime Projection + Settlement State
**환경**: AWS `ca-central-1`, Managed Service for Apache Flink (`tablepulse-realtime`)
**테스트 일자**: 2026-09-03
**테스트 방식**: 실제 Kinesis 스트림에 이벤트를 직접 발행하고, DynamoDB 서빙 테이블에 반영된 값을 조회하여 검증하는 수동 스모크 테스트

---

## 1. 사전 조건

```bash
export AWS_DEFAULT_REGION=ca-central-1
STREAM=tablepulse-restaurant-events    # 메인 이벤트 스트림 (order/inventory)
SETTLE=tablepulse-settlement-events    # 정산 전용 스트림
TABLE=tablepulse-realtime              # 서빙 캐시 테이블
FX=/mnt/e/tablepulse/flink/tests/fixtures
```

- `send()`: `$STREAM`에 이벤트 발행 (partition key = `event_id`)
- `settle()`: `$SETTLE`에 정산 메시지 발행 (partition key = `store_id#ingredient_id`)
- `inv()`: `STORE#STORE-001` / `INGREDIENT#ING-001` 아이템을 조회하여 재고 관련 필드를 표로 출력

---

## 2. DynamoDB 키 구조 (`tablepulse-realtime` 테이블)

Single-Table Design을 사용하며, 한 테이블 안에 서로 다른 종류의 아이템이 PK/SK 접두어(prefix)로 구분되어 함께 저장된다. PK/SK는 각각 여러 정보를 하나의 문자열로 합성한 값이며, 그 자체가 데이터의 종류와 소속을 나타내는 식별자 역할을 한다.

| PK 패턴 | SK 패턴 | 의미 | 소유 컴포넌트 |
|---|---|---|---|
| `STORE#<store_id>` | `INGREDIENT#<ingredient_id>` | 특정 매장의 특정 재료 실시간 재고 상태 | Flink(서빙 필드) + Settlement(정산 필드) 공동 소유 |
| `STORE#<store_id>` | `MENU#<menu_id>` | 특정 매장의 특정 메뉴 판매 집계 | Flink (`StoreMenuSalesAggregator`) |
| `STORE#<store_id>` | `SALES` | 특정 매장의 매장 전체 판매 집계(주문 건수, 매출) | Flink (`StoreSalesAggregator`) |
| `RECON#STORE#<store_id>#INGREDIENT#<ingredient_id>` | `WINDOW#<ISO timestamp>` | 특정 (매장, 재료) 조합의 5분 Reconciliation 윈도우 메타데이터 | TRE-29 Reconciliation |

읽는 방법: PK의 `#`로 구분된 각 구간은 "어떤 종류의 개체인지 + 그 개체의 식별자"를 순서대로 나열한 것이다. 예를 들어 `RECON#STORE#STORE-001#INGREDIENT#ING-001`은 "이건 Reconciliation 메타데이터이고, 대상은 STORE-001 매장의 ING-001 재료다"를 하나의 문자열로 표현한 것이다. SK의 `WINDOW#2026-09-03T03:00`은 "이 레코드가 어느 5분 윈도우에 대한 것인지"를 나타낸다.

같은 PK(`STORE#STORE-001`) 아래 SK만 다르게 여러 종류(`INGREDIENT#...`, `MENU#...`, `SALES`)를 두는 이유는, 매장 하나의 화면을 그릴 때 `Query PK = STORE#STORE-001`로 그 매장에 관련된 모든 정보를 한 번에 가져올 수 있게 하기 위함이다. Reconciliation 메타데이터는 서빙 조회 경로와 접근 목적이 다르므로(운영/감사용) PK 앞에 `RECON#`을 별도로 붙여 서빙 데이터와 섞이지 않게 구분한다.

### `INGREDIENT#` 아이템 필드 구성

| 필드 | 소유 | 설명 |
|---|---|---|
| `current_quantity_projection` | Flink | `settled_quantity` + cutoff 이후 live delta로 계산되는 잠정 현재고 |
| `recent_consumption_quantity_1h` | Flink | 최근 1시간 CONSUMPTION 합계 (rate 아님, quantity 절대합). 5분 단위 12개 슬라이딩 윈도우로 구현되어, 60분이 지난 조각부터 개별적으로 만료됨 |
| `last_applied_sequence` | Flink | Flink가 마지막으로 반영한 이벤트 시퀀스 |
| `unit` | Flink | 수량 단위 (예: `g`) |
| `settled_sequence` | Settlement | 정산이 검증을 완료한 cutoff 시퀀스 |
| `settled_quantity` | Settlement | cutoff 시점 기준 확정 수량 |
| `settlement_version` | Settlement | 정산 자체의 버전 (monotonic, stale 판단 기준) |

---

## 3. 테스트 결과

### 3.1 Dedup — 완료

동일 `event_id`를 가진 이벤트를 중복 발행했을 때 한 번만 처리됨을 확인.

### 3.2 Phase 3 — Invalid 분기 — 완료

정상 `order_created` 이벤트의 `domain` 필드를 `restaurant` → `grocery`로 조작하여 발행.

- Flink 애플리케이션 상태: `RUNNING` 유지 (재시작 없음)
- serving 테이블 값 불변
- 결론: Contract Validation을 통과하지 못하는 이벤트가 파이프라인 전체를 중단시키지 않고 reject 카운터로만 처리됨을 확인

### 3.3 Phase 4+5 — Inventory + Settlement — 완료

`settled_sequence` / `settled_quantity` / `settlement_version` / cutoff 이후 live delta의 상호작용을 검증.

| 단계 | 조작 | cons1h | cur | lastseq | sqty | ssq | ver |
|---|---|---|---|---|---|---|---|
| 5a | Settlement 최초 발행 (`ssq=41, sqty=5000.00, ver=5`) | 0 | 5000 | 41 | 5000 | 41 | 5 |
| 5b | `inventory_consumed` seq=42, 150g 소비 | 150 | 4850 | 42 | 5000 | 41 | 5 |
| 5c | Stale settlement 발행 (`ssq=40, sqty=9999.00, ver=3`) | 150 | 4850 | 42 | 5000 | 41 | 5 |
| 5d | Re-base settlement 발행 (`ssq=42, sqty=4850.00, ver=6`) | 150 | 4850 | 42 | 4850 | 42 | 6 |
| 5e | 5d와 동일한 메시지 재발행 | 150 | 4850 | 42 | 4850 | 42 | 6 |

**5a**: Settlement이 최초 기준선(base)을 세움. 아직 실시간 이벤트가 없어 `cur = settled_quantity` 그대로.

**5b**: 실시간 `inventory_consumed`가 cutoff(41) 이후 시퀀스(42)로 도착. `cur = settled_quantity(5000) + live delta(-150) = 4850`으로 잠정 반영됨. 이 시점의 `sqty`/`ssq`는 아직 5a 값(5000/41) 그대로이며, 150은 검증되지 않은 잠정치로 correction bucket에 존재.

**5c**: `settlement_version=3`은 이미 적용된 `version=5`보다 작으므로 stale로 판정되어 거부됨. 값과 버전 모두 불변. Flink가 메시지를 파싱은 하되 버전 비교 후 의도적으로 반영을 거부하는 정상 동작이며, 파이프라인 에러나 재시작은 발생하지 않음.

**5d**: Reconciliation이 Bronze 원본을 근거로 독립적으로 재계산한 결과(`4850.00`)가 도착. `settled_sequence`/`settled_quantity`가 42/4850으로 전진하며, 5b에서 잠정치로 쌓여있던 correction bucket(seq42, delta -150)이 새 base로 흡수되어 제거됨. 결과적으로 `cur` 값 자체는 5b와 동일하게 유지되지만, 그 값을 구성하는 근거가 "base(5000) + 잠정 delta(-150)"에서 "base(4850) + 잠정 delta(0)"로 바뀜.

> 주의: 5d에서 값이 안 바뀐 것은 Flink의 계산이 우연히 정확했기 때문이며, Settlement이 Flink 값을 참조하거나 검증해서 보장한 것이 아니다. Settlement은 Flink의 기존 계산과 무관하게 Bronze로부터 완전히 독립적으로 값을 재계산하여 무조건 덮어쓰는 방식으로 동작한다. `settlement_version`은 값의 변경 여부와 무관하게, 유효한(stale이 아닌) 정산이 적용될 때마다 증가한다.

**5e**: 동일 `version=6`을 재발행. 기존 버전보다 크지 않으므로(6 > 6 아님) 무시됨 — 멱등성(idempotency) 확인. Kinesis의 at-least-once 전달 특성상 발생 가능한 중복 도착 상황에서도 값이 이중 반영되지 않음을 검증.

### 3.4 Phase 6 — 재시작 복구 — 완료

Managed Flink 앱을 graceful stop(스냅샷 생성) 후 `RESTORE_FROM_LATEST_SNAPSHOT`으로 재시작하여 state 복구를 검증.

- 재시작 후 신규 이벤트(`order_created`, 새 `event_id`) 발행 → `today_order_count`가 0으로 리셋되지 않고 기존 누적값 위에 이어서 증가
- 재시작 전 마지막으로 적용된 Settlement 상태(`settled_sequence`, `settlement_version`)가 재시작 후에도 그대로 유지됨
- 결론: Flink managed state가 checkpoint/snapshot을 통해 안전하게 복구되며, Kinesis 소비 위치도 마지막 처리 지점 이후부터 정상적으로 이어서 재개됨을 확인

> 참고: 이 테스트는 TRE-29(Reconciliation)와 무관하게 Flink/MSF 자체의 checkpoint 메커니즘만으로 검증 가능한 항목이며, TRE-29 구현 여부와 관계없이 완료된 항목이다.

### 3.5 Phase 7 — RECON#WINDOW# 메타데이터 (TRE-25 → TRE-29 계약 산출물) — 완료

Flink가 처리 결과를 집계하여 `RECON#STORE#<id>#INGREDIENT#<id>` / `WINDOW#<ts>` 아이템에 정확히 기록하는지 검증. ING-101에 5분 윈도우 안에서 정상 3건(seq 1,2,3) + 동일 event_id 중복 2건 + 계약위반(unit 필드 제거) 1건 + 파싱 불가능한 비-JSON 바이트 1건을 혼합 발행.

| 항목 | 결과 |
|---|---|
| `accepted_count` | 3 |
| `duplicate_count` | 2 |
| `contract_reject_count` | 1 |
| `input_record_count` | 6 (= 3+2+1, parse_reject 불포함) |
| `max_seen_sequence` / `last_contiguous_sequence` | 3 / 3 |
| `unresolved_gap_count` | 0 |

파싱 실패 이벤트(비-JSON)는 `ingredient_id`를 알 수 없어 이 윈도우의 `input_record_count`에 포함되지 않고, 별도의 `RECON#STORE#<id>#INGREDIENT#unknown` 아이템으로 분리되어 `contract_reject_count=1`(귀속 불가 이벤트를 이 카테고리로 잠정 분류)로 집계됨을 확인. `accepted + duplicate + contract_reject (+ 해당 윈도우에 귀속되는 parse_reject) = input_record_count` 불변식이 성립.

> 관찰 사항: 별도로 조회한 과거(Phase 4/5, ING-001) 윈도우에서는 `max_seen_sequence=42`인데 `last_contiguous_sequence=0`, `unresolved_gap_count=41`로 집계된 사례가 발견됨. 이는 Settlement으로 `settled_sequence=41`이 base로 미리 세팅된 뒤 seq=42 이벤트 하나만 실제로 수신된 경우로, 시퀀스 추적기가 "Settlement으로 건너뛴 구간"을 인지하지 못하고 1~41을 실제 gap으로 잘못 집계할 가능성을 시사한다. TRE-29 Reconciliation Lambda가 이 카운트를 그대로 신뢰할 경우 정상 상황을 FAIL로 오판해 불필요한 Targeted Settlement를 유발할 위험이 있어 추가 확인이 필요하다.

### 3.6 Phase 8 — Sequence 연속성 / Gap 처리 — 완료

ING-102에 대해 seq 1,2,3 연속 발행 후 seq=5(4를 건너뜀)를 발행하여 gap을 유도하고, 이후 seq=4를 발행하여 gap 해소를 검증.

| 단계 | 조작 | last_applied_sequence | cons1h | cur |
|---|---|---|---|---|
| 8a | seq 1,2,3 연속 발행 | 3 | 30 | -30 |
| 8b | seq=5 발행 (4 누락, gap 발생) | 3 (불변) | 30 (불변) | -30 (불변) |
| 8c | seq=4 발행 (gap 해소) | 5 | 50 | -50 |

seq=5는 4가 도착하기 전까지 pending gap buffer에 보류되어 projection에 반영되지 않고, seq=4 도착 시 4·5가 한꺼번에 순서대로 적용됨을 확인. 최종 RECON 집계에서도 `max_seen_sequence=5`, `last_contiguous_sequence=5`, `unresolved_gap_count=0`으로 gap이 완전히 해소된 것으로 기록됨.

> 미실행 항목: gap이 grace 기간(`sequence_gap_grace_ms`) 내에 해소되지 않아 `GAP_PENDING → CONFIRMED_GAP`으로 전이되는 케이스(8d, gap 포기 시나리오)는 별도 ingredient로 테스트 예정이었으나 이번 라운드에서 실행되지 않음.

### 3.7 Phase 9 — inventory_received 경로 — 완료

ING-103에 대해 입고(received) → 소비(consumed) → 과거 시점 입고(received, occurred_at을 2시간 전으로 설정) 순으로 발행.

| 단계 | 조작 | cur | cons1h | last_receipt_at |
|---|---|---|---|---|
| 9a | 입고 5000 (occurred_at=now) | 5000 | 0 | now |
| 9b | 소비 150 | 4850 | 150 | now (9a값 유지) |
| 9c | 입고 1000 (occurred_at=now−2h) | 5850 | 150 (불변) | now (9a값 유지, 과거 입고로 덮어쓰지 않음) |

입고 이벤트는 수량에는 반영되지만 `recent_consumption_quantity_1h` 집계 대상에서 제외됨을 확인. 또한 `occurred_at` 기준으로 더 과거인 입고가 뒤늦게 도착해도, arrival 순으로 `last_receipt_at`을 덮어쓰지 않고 더 최신 occurred_at 값을 유지함을 확인.

### 3.8 Phase 10 — 범위 밖 이벤트 무해성 — 완료

`purchase_order_created`(이 Flink job의 처리 대상 외 이벤트)와 비-JSON 깨진 바이트를 발행.

- `purchase_order_created` 발행 후 해당 `ingredient_id`(ING-201)로 조회 시 서빙 테이블에 아이템이 생성되지 않음 확인 (dedup은 통과하되 어떤 projection 필터에도 매칭되지 않아 write 자체가 발생하지 않음)
- Flink 애플리케이션 상태 `RUNNING` 유지, 최근 로그에서 재시작/크래시 시그널 0건 확인

### 3.9 Phase 11 — 소비량 1시간 윈도우 Pruning — 완료

ING-104에 대해 `occurred_at`을 각각 50분 전, 10분 전, 90분 전으로 조작한 소비 이벤트 3건(100/200/50)을 순차 발행.

| 단계 | 조작 | cons1h | cur |
|---|---|---|---|
| 1 | 소비 100 (occ −50분), 소비 200 (occ −10분) | 300 | -300 |
| 2 | 소비 50 (occ −90분, 1h 윈도우 밖) | 300 (불변) | -350 |

90분 전 소비는 재고 수량(`current_quantity_projection`)에는 그대로 반영되지만, `recent_consumption_quantity_1h` 집계에서는 1시간 슬라이딩 윈도우 밖으로 판단되어 제외됨을 확인. Bronze 원본에는 해당 이벤트가 그대로 보존되며, 삭제되는 것이 아니라 이 특정 집계 필드의 계산 범위에서만 제외되는 것임에 유의.

---

## 4. 확인된 불변식

- `current_quantity_projection = settled_quantity + (cutoff 이후 contiguous live delta 합)`
- `settlement_version`은 monotonic하며, 새 정산의 버전이 기존보다 클 때만 적용
- Invalid/Stale 메시지는 조용히 거부될 뿐 파이프라인 중단이나 예외로 이어지지 않음
- `recent_consumption_quantity_1h`는 정각 리셋이 아닌, 5분 단위 슬라이딩 윈도우 개별 만료 방식
- `input_record_count = accepted_count + duplicate_count + contract_reject_count + parse_reject_count` (단, 키 귀속 불가능한 parse_reject는 별도 `unknown` 아이템으로 분리 집계)
- Sequence gap 발생 시 이후 이벤트는 pending buffer에 보류되며, gap이 해소되면 순서대로 일괄 반영됨
- Checkpoint/snapshot 기반 재시작 시 Flink state와 Kinesis 소비 위치가 함께 복구되어 중복·유실 없이 이어서 처리됨
- 범위 밖 이벤트(`purchase_order_created`, 파싱 불가 데이터)는 서빙 데이터를 오염시키지 않고 파이프라인도 중단시키지 않음

## 5. 후속 작업

- [ ] Phase 8d (gap grace 만료 → `CONFIRMED_GAP` 전이) 시나리오 별도 실행
- [ ] Settlement으로 세팅된 base 이전 구간이 Reconciliation의 `unresolved_gap_count`에 오탐(false positive)으로 잡히는지 여부 확인 — 확인 시 sequence tracker의 settlement fast-forward 로직 점검 필요
- [ ] `recent_order_count_5m`, `today_order_count` 등 SALES 아이템 계열 별도 세부 검증 (현재는 최종 값만 확인, 단계별 증가 과정은 미검증)
- [ ] TRE-29 Reconciliation Lambda 구현 후, 자동 FAIL 판정 → Targeted Settlement 자동 발행 전체 루프 재검증 (현재까지는 Settlement 메시지를 수동으로 발행하여 Flink 소비측만 검증한 상태)

---

## 6. 전체 테스트 현황 요약

| Phase | 대상 | 검증 내용 | 상태 |
|---|---|---|---|
| Dedup | 메인 이벤트 | 동일 `event_id` 중복 발행 시 1회만 처리 | ✅ 완료 |
| 3 | 메인 이벤트 | Contract Validation 실패(도메인 위조) 시 파이프라인 중단 없이 reject 처리 | ✅ 완료 |
| 4+5 | Settlement | `settled_sequence`/`settled_quantity`/`settlement_version`/live delta 상호작용, stale 무시, 멱등성 | ✅ 완료 |
| 6 | Flink 앱 | Checkpoint/snapshot 기반 재시작 후 state 복구 | ✅ 완료 |
| 7 | RECON 메타데이터 | 처리 건수(accepted/duplicate/reject) 집계 정확성, TRE-29용 계약 산출물 생성 | ✅ 완료 (⚠ settlement 구간 gap 오집계 가능성 발견) |
| 8 | Sequence 연속성 | Gap 발생 시 버퍼링, 해소 시 일괄 반영 | ✅ 완료 (8d 미실행) |
| 9 | inventory_received | 입고/소비 분리 집계, 과거 입고의 arrival 순 미반영 | ✅ 완료 |
| 10 | 범위 밖 이벤트 | 무관 이벤트/파싱 실패가 서빙 데이터·파이프라인에 영향 없음 | ✅ 완료 |
| 11 | 1h 윈도우 pruning | 슬라이딩 윈도우 밖 이벤트의 집계 제외 (원본 보존은 유지) | ✅ 완료 |
| — | TRE-29 연동 전체 루프 | Reconciliation 자동 FAIL 판정 → Targeted Settlement 자동 발행 | ⏳ 미착수 (TRE-29 미구현) |
