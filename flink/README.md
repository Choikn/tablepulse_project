# tablepulse-realtime (TRE-25)

실시간 서빙 프로젝션(Serving Projection) 및 정산 상태(Settlement State) 처리를 위한 PyFlink 애플리케이션입니다.

```
Kinesis(<project>-restaurant-events) ─┐
                                      ├─ wire.parse ─ dedup(event_id) ─ sequence check
Kinesis(<project>-settlement-events) ──┘        │
                                          KeyBy(store_id, ingredient_id) | KeyBy(store_id[, menu_id])
                                                │
                        InventoryProjector · StoreSalesAggregator · StoreMenuSalesAggregator · ReconciliationAccumulator
                                                │
                        DynamoDB  <project>-realtime  (single-table, PK/SK prefix로 dataset 구분)
```

* 최종 `stockout_risk`(품절 위험도), `recommended_order_quantity`(권장 발주량), `expected_depletion_at`(예상 소진 시점)은 **여기서 직접 실체화(Materialize)하지 않습니다.** — 의사결정 서비스(Decision Service)가 읽기(Read) 시점에 직접 계산합니다.
* MSF 런타임 환경에서 PyFlink를 자체 제공하므로, 배포 번들에는 본 패키지와 `restaurant_contract`, `boto3`, 그리고 Kinesis 커넥터 JAR 파일만 포함됩니다.

## 디렉터리 구조 (Layout)

| 경로 | 역할 |
| --- | --- |
| `main.py` | MSF 진입점 — 얇은 PyFlink 어댑터 (키드 상태(Keyed State) ↔ 오퍼레이터 객체, 타이머, 싱크 연결) |
| `src/tablepulse_realtime/wire.py` | Kinesis JSON 레코드 → `WireEvent` / `WireReject` 변환 (`restaurant_contract` 재사용) |
| `.../dedup.py`, `.../sequence.py` | `event_id` 중복 제거; 비즈니스 시퀀스 연속성 보장 + 갭 유예(gap grace) 처리 |
| `.../inventory.py`, `.../settlement.py` | 정산 기준치(settled base) + 컷오프 이후 실시간 델타, 5분 보정 버킷, 이전 버전 무시(stale-version guard) |
| `.../sales.py` | `order_created` → `store_realtime_sales` / `store_menu_realtime_sales` 실시간 집계 |
| `.../reconciliation.py` | `ingested_at` 기준 5분 윈도우 메타데이터 집계 (TRE-29 입력 데이터) |
| `.../projections.py`, `.../sinks/` | DynamoDB 아이템 스키마 구조 + 멱등성을 보장하는 조건부 `update_item` 싱크 |
| `.../pipeline.py` | 단위 테스트와 `main.py`에서 동일하게 공유/미러링하는 인프로세스 파이프라인 배선 로직 |

실제 비즈니스 핵심 로직은 오퍼레이터 클래스 내에 위치하며, **Flink 클러스터 없이도** `tests/` 단위 테스트를 통해 검증됩니다. `main.py` 및 `sources.py`는 PyFlink를 임포트하며 배포 단계에서 검증됩니다.

## 로컬 개발 (Develop)

```bash
uv sync --dev
uv run ruff check .
uv run pytest -v
```

로컬 MiniCluster 실행 (선택 사항, JRE 및 Kinesis 커넥터 JAR 필요):

```bash
uv sync --extra flink
uv run python main.py
```

## MSF 번들 빌드 및 배포 (Build & deploy)

```bash
bash scripts/build_bundle.sh                 # -> flink/build/app.zip 생성

LAKE=$(cd ../infra/stacks/realtime && terraform output -raw lake_bucket_name)
KEY=system/flink/artifacts/app-$(date +%Y%m%d%H%M%S).zip
aws s3 cp build/app.zip "s3://$LAKE/$KEY"

# 업로드한 번들을 테라폼 변수로 지정하여 인프라 반영
cd ../infra/stacks/realtime
terraform apply -var "flink_app_bundle_s3_key=$KEY"

# 애플리케이션 시작 (또는 최신 스냅샷 기반 업데이트 및 재시작)
aws kinesisanalyticsv2 start-application \
  --application-name "$(terraform output -raw flink_application_name)" \
  --run-configuration '{"ApplicationRestoreConfiguration":{"ApplicationRestoreType":"RESTORE_FROM_LATEST_SNAPSHOT"}}'
```

`terraform plan` 및 `validate`는 실제 번들 파일이 S3에 없어도 통과합니다 (`flink_app_bundle_s3_key` 기본값으로 플레이스홀더 키가 지정되어 있음).

main 브랜치 CD에서는 위 빌더를 재사용한다. `flink/**`, 관련 contract 또는
realtime Terraform 변경이 있으면 번들을
`system/flink/artifacts/app-<commit-sha>.zip`에 업로드하고, realtime Terraform
stack에 해당 key를 전달해 plan/apply한다. 동일 SHA artifact가 이미 존재하면
SHA-256 metadata를 검증하고 덮어쓰지 않는다. Terraform plan에 Flink application
이외의 변경이나 delete가 포함되면 자동 배포를 중단한다.

## Stateful restore compatibility (TRE-48)

Stateful operator identity와 descriptor 계약은 `stateful_topology.json`에 있다.
배포 전 gate는 다음 명령으로 실행한다.

```bash
uv run python scripts/check_state_compatibility.py \\
  --baseline stateful_topology_baseline.json
```

baseline과 현재 production topology는 Managed Flink version 11의 legacy
auto-generated identity를 보존한다. 실제 AWS snapshot은 explicit UID graph와
매핑되지 않았으므로 runtime operator에는 explicit UID를 추가하지 않는다.
Python 3.11/PyFlink 1.20.5 MiniCluster의 Legacy→Legacy restore와 AWS
state-preserving restore가 이 경계를 검증한다. explicit UID migration은 별도
실제 production savepoint 증거 없이는 gate가 허용하지 않는다.
`SKIP_RESTORE_FROM_SNAPSHOT`, state 삭제, DynamoDB 초기화는 이 gate가 자동으로
선택하지 않는다.

`tests/test_restore_compatibility.py`는 동일/정적 변경/UID 변경/descriptor
변경/unknown baseline 및 검증된 legacy migration 분류를 검증한다.
실제 restore 재현에는 `restore_harness.py`와 Python 3.11 전용
`.venv-flink-integration` 환경을 사용한다.

## 배포 후 스모크 테스트 (완료 기준, Done-criteria)

1. 정규화된 `order_created` JSON을 `<project>-restaurant-events` 스트림으로 전송 (`aws kinesis put-record ...`) → `<project>-realtime` 테이블에 데이터 생성 확인 (PK `STORE#<id>` / SK `SALES`, `MENU#<menu_id>`).
2. **동일한** 레코드를 재전송 → 집계 카운트가 변하지 않아야 함 (`event_id` 기반 멱등 중복 제거 동작 확인).
3. `<project>-settlement-events` 스트림으로 `inventory_settlement` 제어 메시지 전송 → 같은 `inventory_realtime_state` 아이템(PK `STORE#<id>` / SK `INGREDIENT#<id>`)에서 `current_quantity_projection == settled_quantity + 컷오프 이후 실시간 delta` 수식 일치 + `settlement_version` 갱신 확인 (settlement 값은 이 아이템에 embed됨).
4. 더 낮은 cutoff `settled_sequence`의 과거 정산 메시지 전송 → 무시(Drop).
   같은 cutoff에서는 더 낮거나 같은 `settlement_version`만 무시한다.
5. `RESTORE_FROM_LATEST_SNAPSHOT` 옵션으로 애플리케이션 재시작 트리거 → 서빙 테이블의 연속성이 깨지지 않고 유지되는지 확인.

## 정산 제어 메시지 규격 (Settlement control message)

`<project>-settlement-events` 스트림으로 유입되는 단일 평면 JSON 규격 (상세 스키마: `docs/data-processing/04-realtime-processing.md` §8):

```json
{
  "message_type": "inventory_settlement",
  "store_id": "STORE-001",
  "ingredient_id": "ING-001",
  "settled_sequence": 40,
  "settled_quantity": "5000.00",
  "settlement_version": 7,
  "settled_at": "2026-09-03T02:00:00Z",
  "reconciliation_run_id": "recon-20260903-1025"
}
```
