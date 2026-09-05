# TABLEPULSE Terraform 구조와 Stack 책임

이 문서는 code와 함께 관리되는 Terraform 기술 Source of Truth다. Linear의
`TABLEPULSE — Terraform 구조 및 모듈화 가이드`는 구조를 선택한 배경과 팀의 방향을
설명하고, 실제 directory, state key, resource ownership, 실행 절차는 이 문서와
Terraform configuration을 따른다.

## 기본 원칙

```text
modules/
= 재사용 가능한 Terraform 구성요소
= 직접 terraform apply 하지 않음

stacks/
= 실제 Root Module
= terraform init / plan / apply 실행 위치
= stack별 state를 소유
```

TABLEPULSE DEV는 하나의 AWS Account 안에서 운영된다. 리소스의 Terraform 소유자는
담당자가 아니라 stack/state다. 하나의 AWS resource를 두 state에서 중복 관리하지 않는다.

## Directory와 State

```text
infra/
├── bootstrap/
├── modules/
└── stacks/
    ├── foundation/
    ├── realtime/
    ├── application-runtime/
    └── application-batch/
```

| Stack | State key | 책임 |
| --- | --- | --- |
| `bootstrap` | `tablepulse/bootstrap/terraform.tfstate` | Terraform state bucket, GitHub OIDC Provider, PR Terraform Plan Role |
| `foundation` | `tablepulse/dev/foundation/terraform.tfstate` | VPC, subnet, shared network foundation |
| `realtime` | `tablepulse/dev/realtime/terraform.tfstate` | S3 Data Lake, Kinesis, Firehose Bronze delivery |
| `application-runtime` | `tablepulse/dev/application-runtime/terraform.tfstate` | ECR, RDS, ECS/Fargate, Backend API, Outbox Worker, Realtime Producer, internal ALB, Runtime IAM/SG, image CD Role |
| `application-batch` | `tablepulse/dev/application-batch/terraform.tfstate` | Glue Catalog, Athena Workgroup, Batch lake execution IAM |

Terraform state bucket과 Data Lake bucket은 분리한다. State bucket에는 versioning,
encryption, public access block, `prevent_destroy`, S3 native lockfile을 유지한다.

## Resource Ownership

### foundation

`foundation`은 모든 runtime이 공유하는 network base만 관리한다.

```text
VPC
Public / Private subnet
Route / Internet Gateway / NAT 등 network resource
```

Backend, RDS, ECR, ECS를 foundation에 넣지 않는다. 이들은 shared network base가 아니라
TABLEPULSE Operational Application의 lifecycle을 가진다.

### realtime

`realtime`은 Event transport와 raw Bronze delivery를 소유한다.

```text
Kinesis Data Streams
Firehose
S3 Data Lake / Bronze delivery
관련 IAM / logging
```

### application-runtime

`application-runtime`은 Operational Backend와 image delivery를 소유한다.

```text
ECR backend-runtime / generator-runtime
RDS PostgreSQL
ECS Cluster / Task Definition / Service
Backend API
Outbox Worker
Realtime Producer
Internal ALB
Runtime IAM / Security Group
GitHub Actions image CD Role
```

Backend와 Outbox Worker는 같은 backend image를 사용하고, Realtime Producer는 generator
image를 사용한다. CD workflow는 immutable image를 publish하고, 배포된 tag를 Terraform
configuration에 기록한 뒤 ECS task definition rollout까지 수행한다.

### AWS 초기 Bootstrap

RDS는 private subnet에 있고 Backend/Outbox 서비스는 빈 operational DB를 대상으로 시작하면
안 된다. 따라서 초기 배포는 아래 순서를 따른다.

```text
1. Backend image publish (Stable Master seed 포함)
2. application-runtime apply: Bootstrap task 정의, Backend/Outbox desired_count=0
3. Bootstrap RunTask: SNAPSHOT_S3_URI 지정
   → Alembic migration
   → PostgreSQL Master seed bootstrap
   → Historical final snapshot bootstrap
4. Bootstrap task 성공 확인
5. application-runtime apply: Backend API=1, Outbox Worker=1, Realtime Producer=0
```

Bootstrap task의 `SNAPSHOT_S3_URI`는 `s3://<lake-bucket>/bootstrap-snapshots/run_id=<run_id>/snapshot.json`
형식이다. Stable Master는 image의 `generator/seeds/restaurant`에 포함되며, snapshot은 task role의
S3 read 권한으로 내려받는다. 로컬 Compose는 이 경로를 사용하지 않고 `SNAPSHOT_PATH` bind mount를
계속 사용한다.

Master seed 변경, 새 Historical snapshot 적용, 기존 RDS reset 같은 후속 운영 절차는 별도 runbook으로
명시한 뒤 수행한다. 현재 one-off task는 최초 RDS 초기화를 위한 경로이며, 서비스가 실행 중인 DB에
snapshot을 덮어쓰는 자동 배포 메커니즘이 아니다.

### application-batch

`application-batch`은 authoritative Silver/Gold batch 처리와 query control plane을 위한
resource만 소유한다.

```text
Glue Catalog Database
Athena Workgroup
Batch lake execution IAM policy
향후 Batch / Reconciliation workflow resource
```

## Module 책임

| Module | 책임 | 현재 호출 Stack |
| --- | --- | --- |
| `network` | VPC와 subnet | `foundation` |
| `storage` | Data Lake S3 | `realtime` |
| `streaming` | Kinesis, Firehose, Bronze delivery IAM | `realtime` |
| `database` | RDS PostgreSQL, subnet group, RDS security group | `application-runtime` |
| `compute` | Silver ETL Lambda와 해당 ECR / Lambda IAM | `application-batch` |
| `application-runtime` | Backend/Generator ECR, ECS, ALB, Runtime task role / security group | `application-runtime` |
| `batch` | Batch workflow 구성요소 | 향후 `application-batch` |
| `realtime` | Flink projection 구성요소 | 향후 `realtime` |
| `reconciliation` | reconciliation schedule/worker 구성요소 | 향후 해당 control-plane stack |
| `observability` | CloudWatch metric/alarm 구성요소 | 필요 시 각 stack |

## Stack 간 의존성

```text
bootstrap
   ↓ GitHub identity / OIDC provider output
application-runtime

foundation ──┐
             ├── application-runtime
realtime ────┘

realtime ─────── application-batch
```

`application-runtime`은 Foundation의 VPC/subnet, Realtime의 Kinesis output, Bootstrap의
GitHub repository/OIDC identity output을 참조한다. `application-batch`은 Realtime의 lake
output만 참조한다.

## GitHub Actions / OIDC

| Variable | 소유 Stack | 용도 |
| --- | --- | --- |
| `AWS_CI_ROLE_ARN` | `bootstrap` | Pull Request Terraform Plan. AWS read/state lock 중심 권한 |
| `AWS_CD_ROLE_ARN` | `application-runtime` | main branch의 container image publish Role |
| `AWS_RUNTIME_DEPLOY_ROLE_ARN` | `application-runtime` | main branch에서 Runtime image tag를 Terraform apply하는 Role |
| `ECR_BACKEND_REPOSITORY` | `application-runtime` | Backend/Outbox image repository name |
| `ECR_GENERATOR_REPOSITORY` | `application-runtime` | Generator/Realtime Producer image repository name |

`AWS_CD_ROLE_ARN`은 `AWS_CI_ROLE_ARN`을 재사용하지 않는다. CD publish Role은 GitHub main
branch workflow만 Assume할 수 있고, `application-runtime`이 만든 두 ECR repository에만 image
push 권한을 가진다. `AWS_RUNTIME_DEPLOY_ROLE_ARN`은 별도 Role이며, application-runtime state와
해당 ECS task definition/service rollout만 수행한다.

`.github/workflows/cd.yml`은 immutable `sha-<commit>` image를 ECR에 push한 뒤 그 tag를
`infra/stacks/application-runtime/terraform.tfvars`에 commit한다. 이어서 Terraform이 task
definition과 ECS service를 갱신한다. 이 순서를 통해 ECS를 Terraform 밖에서 직접 변경하지 않고,
다음 수동 `terraform plan`이 이전 image tag로 rollback을 제안하는 상태를 방지한다. GitHub Actions
bot의 main branch push가 branch protection에 의해 허용되어야 한다.

Repository name은 Bootstrap remote-state output의 `github_org`, `github_repo`를 기준으로
사용한다. Bootstrap이 Application Runtime state를 역으로 읽지는 않는다.

`application-runtime`의 GitHub provider는 실행 환경의 `GITHUB_TOKEN`을 사용한다. GitHub
Repository Variable을 갱신하는 apply는 Actions Variable write 권한이 있는 token으로만 실행한다.

## CI

`.github/workflows/ci.yml`은 `foundation`, `realtime`, `application-runtime`,
`application-batch` 각각을 Terraform Plan 단위로 검사한다. 새 stack을 추가할 때는 다음을
함께 수정한다.

```text
paths-filter output
Terraform matrix
stack gate case
state key
이 문서의 ownership table
```

## 실행 순서

```text
1. bootstrap                 # 팀 전체 최초 1회
2. foundation
3. realtime
4. application-runtime
5. application-batch
```

각 stack directory에서 다음 순서로 실행한다.

```bash
terraform fmt -check -recursive
terraform init -lockfile=readonly
terraform validate
terraform plan
```

각 Root Stack의 `.terraform.lock.hcl`은 Git에 commit한다. Windows와 WSL/Linux CI를 함께
지원해야 하므로 provider 변경 전용 작업에서 각 Stack마다 아래 명령으로 checksum을 갱신한다.

```bash
terraform providers lock \
  -platform=linux_amd64 \
  -platform=windows_amd64
```

일상적인 개발과 CI에서는 `-lockfile=readonly`를 사용하며, `terraform init -upgrade`는
provider upgrade를 의도적으로 검토하는 별도 변경에서만 실행한다.

같은 stack에 동시에 apply하지 않는다. apply 전에는 예상하지 않은 destroy/replace가 없는지
반드시 확인한다. state 경계 변경은 별도 migration 작업이며,
[`state-migration-application-runtime.md`](state-migration-application-runtime.md)를 따른다.

## Secret

다음 값은 Git, committed `terraform.tfvars`, Terraform backend 설정에 저장하지 않는다.

```text
database password
AWS access key
API key
GitHub token
개인 local override
```

RDS password는 managed secret을 통해 ECS task에 전달한다. `GITHUB_TOKEN`도 Terraform 실행
환경에서만 제공한다.
