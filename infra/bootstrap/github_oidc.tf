# ---------------------------------------------------------------------------
# GitHub Actions OIDC (TRE-33)
#
# PR CI(.github/workflows/ci.yml)가 장기 AWS Access Key 없이
# `terraform plan`을 실행할 수 있도록 GitHub OIDC Provider + IAM Role을 만든다.
#
# 계정당 1회만 적용한다. 팀원 누구든 아래 순서로 로컬에서 실행하면 된다.
#
#   cd infra/bootstrap
#   terraform init
#   terraform apply
#
# apply 후 출력되는 github_actions_ci_role_arn 값을
# GitHub repo > Settings > Secrets and variables > Actions > Variables 에
# AWS_CI_ROLE_ARN 이름으로 등록해야 workflow에서 참조할 수 있다.
# ---------------------------------------------------------------------------

variable "github_org" {
  description = "GitHub organization/user"
  type        = string
  default     = "de-ai-project-team"
}

variable "github_repo" {
  description = "GitHub repository name"
  type        = string
  default     = "tablepulse"
}

# 2026-07-15 이후 생성/변경된 리포지토리는 GitHub가 OIDC sub claim에
# 이름이 아닌 불변 ID(owner_id/repo_id)를 포함시켜 발급한다
# (리포/조직명이 재사용돼도 예전 이름으로 토큰이 위조되지 않도록 하는 보안 강화).
# `gh api repos/${github_org}/${github_repo} --jq "{repo_id: .id, owner_id: .owner.id}"` 로 조회.
variable "github_org_id" {
  description = "GitHub organization의 불변 숫자 ID (OIDC sub claim 검증용)"
  type        = string
  default     = "310942235"
}

variable "github_repo_id" {
  description = "GitHub repository의 불변 숫자 ID (OIDC sub claim 검증용)"
  type        = string
  default     = "1349404686"
}

# AWS는 더 이상 thumbprint로 IdP 인증서를 검증하지 않고 자체 신뢰 CA 목록으로 검증한다.
# thumbprint_list는 (Terraform AWS Provider >= 5.81) 생략 가능하다.
resource "aws_iam_openid_connect_provider" "github_actions" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

# main으로 향하는 Pull Request에서 실행되는 workflow만 이 Role을 맡을 수 있다.
data "aws_iam_policy_document" "github_actions_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github_actions.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringLike"
      variable = "token.actions.githubusercontent.com:sub"
      values = [
        "repo:${var.github_org}@${var.github_org_id}/${var.github_repo}@${var.github_repo_id}:pull_request",
      ]
    }
  }
}

resource "aws_iam_role" "github_actions_ci" {
  name               = "${var.project_name}-github-actions-ci"
  assume_role_policy = data.aws_iam_policy_document.github_actions_trust.json
}

# read/plan 전용: AWS 관리형 ReadOnlyAccess만 부여한다 (apply 권한 없음).
resource "aws_iam_role_policy_attachment" "github_actions_ci_readonly" {
  role       = aws_iam_role.github_actions_ci.name
  policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess"
}

# ReadOnlyAccess에는 없는, `terraform plan` 실행에 필요한 최소 쓰기 권한.
# - S3 backend의 state 파일 읽기
# - use_lockfile(S3 native lock)이 plan 중 생성/해제하는 .tflock 오브젝트 쓰기/삭제
data "aws_iam_policy_document" "github_actions_ci_state_access" {
  statement {
    sid       = "TerraformStateRead"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:ListBucket"]
    resources = [
      aws_s3_bucket.terraform_state.arn,
      "${aws_s3_bucket.terraform_state.arn}/*",
    ]
  }

  statement {
    sid       = "TerraformStateLockfile"
    effect    = "Allow"
    actions   = ["s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.terraform_state.arn}/*.tflock"]
  }
}

resource "aws_iam_role_policy" "github_actions_ci_state_access" {
  name   = "${var.project_name}-ci-state-access"
  role   = aws_iam_role.github_actions_ci.id
  policy = data.aws_iam_policy_document.github_actions_ci_state_access.json
}

output "github_actions_ci_role_arn" {
  description = "GitHub Actions PR CI가 assume하는 IAM Role ARN (GitHub repo variable AWS_CI_ROLE_ARN에 등록)"
  value       = aws_iam_role.github_actions_ci.arn
}
