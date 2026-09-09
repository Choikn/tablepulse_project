# TABLEPULSE Targeted Reconciliation Demo

이 문서는 AWS `ca-central-1` dev 환경에서 TRE-29 복구 흐름을 영상으로
재현하는 운영자용 playbook이다. 업무 테이블을 직접 수정하지 않고, 매 실행마다
고유한 `RECON-DEMO-*` store/ingredient를 사용한다.

## 1. Scenario

```text
valid sequence 1
→ tablepulse-restaurant-events
→ Flink
→ DynamoDB quantity 10,000

valid sequence 2 (-500, remaining 9,500)
→ Bronze only (isolated loss fixture)
→ realtime path intentionally skipped

Bronze expected 9,500 != DynamoDB actual 10,000
→ existing Targeted Settlement Step Functions
→ tablepulse-settlement-events
→ Flink
→ DynamoDB quantity 9,500
→ ReVerify PASS
```

sequence 2는 운영 이벤트와 동일한 Restaurant Event Contract v1을 사용한다.
스크립트는 isolated Bronze object만 append하며 DynamoDB/PostgreSQL business state를
직접 쓰지 않는다. DDB correction의 유일한 writer는 계속 Flink다.

## 2. Deployed TRE-29 resources

| 역할 | 실제 AWS resource |
|---|---|
| 5분 trigger | EventBridge Scheduler `tablepulse-dev-recon-5m` (`rate(5 minutes)`, `ENABLED`) |
| detect | Lambda `tablepulse-dev-recon-detect` |
| recovery orchestration | Step Functions `tablepulse-dev-targeted-settlement` |
| correction | Lambda `tablepulse-dev-recon-compute-correction` |
| reverify | Lambda `tablepulse-dev-recon-reverify` |
| realtime events | Kinesis `tablepulse-restaurant-events` |
| settlement control plane | Kinesis `tablepulse-settlement-events` |
| projection/recon rows | DynamoDB `tablepulse-realtime` |
| realtime processor | Managed Flink `tablepulse-realtime` |
| Bronze/audit | S3 `tablepulse-lake` |
| analytical query | Athena DB `tablepulse_dev_lake`, workgroup `tablepulse-dev-batch` |

정기 실행은 현재 시각에서 20분 전의 닫힌 5분 UTC window를 검사한다. 영상용
명령은 먼저 DDB sequence를 읽어 seed와 누락 sequence를 결정하고, Flink가 해당
5분 window와 5분 grace를 닫아 RECON row를 쓸 때까지 기다린다. 이후 동일 Detect
Lambda를 IAM 직접 호출하되 정확한 닫힌 window를 지정한다. Detect가 anomaly 문서를
쓰고 Targeted Settlement를 시작하므로 Ops의 Anomaly Tracker와 Settlement Timeline도
같은 `run_id`로 끝까지 연결된다. EventBridge 호출은 입력이 없으므로 기존 20분 lag
동작을 그대로 유지한다.

## 3. One-command demo

사전 조건은 AWS CLI가 account `827913617635`의 dev resource에 접근할 수 있고,
로컬 Python에 `boto3`가 설치된 것이다.

```bash
./scripts/demo-reconcile.sh
```

고정된 run을 재시도하려면 다음처럼 실행한다.

```bash
./scripts/demo-reconcile.sh --run-id recon-demo-video-01
```

동일 run 재시도는 event를 다시 publish하지 않는다. 완료된 Step Functions execution을
찾아 `ALREADY RECONCILED`와 `REVERIFY: PASS`를 출력한다. 새로운 영상을 찍을 때는
인자 없이 실행하거나 새로운 run id를 사용한다.

## 4. Expected terminal output

```text
TABLEPULSE RECONCILIATION DEMO

[1/4] Publishing sequence 1 through normal realtime Kinesis...
Bronze event : STORED s3://tablepulse-lake/bronze/...-bronze-only.jsonl
Realtime path: INTENTIONALLY SKIPPED

=== BEFORE RECONCILIATION ===
Bronze Expected : 9500
Realtime Actual : 10000
Difference      : +500
last_applied_sequence : 1
settled_sequence      : 0
settled_quantity      : 0
settlement_version     : 0
quantity_basis         : provisional
STATUS: MISMATCH DETECTED

[2/4] Starting existing targeted-settlement state machine...
Settlement published:
  settled_sequence: 2
  settled_quantity: 9500
  settlement_version: 1

[3/4] Waiting for Flink application and ReVerify...
Step Functions: SUCCEEDED | Flink: RUNNING v18

=== AFTER RECONCILIATION ===
Bronze Expected : 9500
Realtime Actual : 9500
Difference      : +0
last_applied_sequence : 2
settled_sequence      : 2
settled_quantity      : 9500
settlement_version     : 1
quantity_basis         : settled
REVERIFY: PASS
RESULT: RECONCILIATION PASS
```

Flink RECON row는 이벤트 수신 후 `5분 window + 5분 grace`에 닫힌다. 새 identity의
첫 준비를 포함한 전체 명령은 약 12~13분 걸린다. 촬영 직전에 미리 실행하거나 대기
구간을 편집한다. State machine의 150초 `WaitForFlink`도 운영 계약 그대로 유지한다.

## 5. Actual dry-run evidence

2026-09-09 sequence-aware dry run:

```text
run_id       recon-demo-sequence-aware-20260909
store_id     RECON-DEMO-EMOSEQUENCEAWARE20260909
ingredient   ING-RECON-EMOSEQUENCEAWARE20260909
window       2026-09-08T18:15:00Z .. 18:20:00Z

FLINK WINDOW
raw_source_count           1
accounted_count            1
max_seen_sequence          1
last_contiguous_sequence   1
unresolved_gap_count       0

BEFORE
Bronze Expected             9500
DynamoDB Actual             10000
Difference                  +500
last_applied_sequence       1
settled_sequence/version    0 / 0
quantity_basis              provisional

SETTLEMENT
settled_sequence            2
settled_quantity            9500
settlement_version          1
reconciliation_run_id       recon-demo-sequence-aware-20260909
settled_at                  2026-09-08T18:29:15.545299Z

AFTER
Bronze Expected             9500
DynamoDB Actual             9500
Difference                  0
last_applied_sequence       2
settled_sequence/version    2 / 1
quantity_basis              settled
Step Functions              SUCCEEDED
Flink                       RUNNING v18
ReVerify                    PASS
Ops anomaly outcome         resolved
Ops step1/step2/step3       present / present / present
Ops settlement timeline     APPLIED
```

감사 산출물:

```text
s3://tablepulse-lake/ops/settlement_history/date=2026-09-08/
  recon-demo-sequence-aware-20260909-RECON-DEMO-EMOSEQUENCEAWARE20260909-
  ING-RECON-EMOSEQUENCEAWARE20260909.jsonl

s3://tablepulse-lake/ops/reconciliation_result/date=2026-09-08/
  recon-demo-sequence-aware-20260909-verify-
  RECON-DEMO-EMOSEQUENCEAWARE20260909-
  ING-RECON-EMOSEQUENCEAWARE20260909.jsonl
```

## 6. What to show in the video

30–90초 편집본은 다음 순서로 만든다. Step Functions의 150초 wait는 jump cut한다.

1. 터미널에서 `./scripts/demo-reconcile.sh` 실행.
2. `Sequence preflight`, `Bronze event: STORED`, `Realtime path:
   INTENTIONALLY SKIPPED`를 보여준다.
3. Flink window metadata와 BEFORE의 `9500 / 10000 / MISMATCH DETECTED`를 보여준다.
4. Detect 결과의 `status=FAIL`, `failed_keys`, `settlements_started`를 보여준다.
5. AWS Step Functions `tablepulse-dev-targeted-settlement`에서
   `ComputeCorrection → WaitForFlink → ReVerify → Resolved`를 보여준다.
6. Kinesis `tablepulse-settlement-events`의 `IncomingRecords` 1을 보여준다.
7. terminal의 AFTER `9500 / 9500 / REVERIFY PASS`와 Ops traceability의
   `Anomaly Tracker outcome=resolved`, `Settlement Timeline=APPLIED`를 보여준다.
8. DynamoDB `tablepulse-realtime`에서 isolated inventory row의
   `settled_sequence=2`, `settled_quantity=9500`, `quantity_basis=settled`를
   보여준다.

Dashboard는 `STORE-001` 전용이므로 isolated reconciliation identity는 표시되지
않는다. 영상에서는 DynamoDB read-only 화면을 사용하며 UI 변경은 필요 없다.

## 7. Idempotency and cleanup

- 같은 run id는 deterministic event id/S3 key/Step Functions execution name을 쓴다.
- 완료된 run 재실행은 seed, loss event, settlement를 중복 발행하지 않는다.
- isolated row와 Bronze/ops records는 복구 감사 evidence이므로 삭제하지 않는다.
- EventBridge schedule, Flink state, production-like store state는 변경하지 않는다.
- 별도 service/task/resource를 만들지 않으므로 실행 후 infrastructure cleanup은 없다.

## 8. Recovery escalation boundary

```text
Checkpoint restore
→ Targeted Settlement       ← 이 데모
→ Partition/window reprocess
→ Full replay
```

이 데모는 targeted correction만 실행한다. snapshot reset, replay, stream purge는
수행하지 않는다.
