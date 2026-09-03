# ---------------------------------------------------------------------------
# GitHub Actions OIDC (TRE-33)
#
# PR CI에서 장기 AWS Access Key 없이 Terraform Plan을 실행한다.
#
# bootstrap은 계정당 1회만 적용한다.
#
#   cd infra/bootstrap
#   terraform init
#   terraform apply
#
# apply 후 출력되는 github_actions_ci_role_arn 값을
# GitHub Repository
#   Settings
#   → Secrets and variables
#   → Actions
#   → Variables
#
# AWS_CI_ROLE_ARN 이름으로 등록한다.
#
# 이 Role 하나를 다음 Terraform Stack의 PR Plan에서 공통 사용한다.
#
# - foundation
# - realtime
# - application-batch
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

# GitHub Actions OIDC Provider는 AWS Account당 하나만 생성한다.
resource "aws_iam_openid_connect_provider" "github_actions" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

# main을 대상으로 하는 Pull Request의 GitHub Actions만
# Terraform Plan Role을 Assume할 수 있다.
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

# Terraform Plan에서 AWS 리소스의 현재 상태를 조회하기 위한 권한.
# Apply/Create/Update/Delete 용도가 아니다.
resource "aws_iam_role_policy_attachment" "github_actions_ci_readonly" {
  role       = aws_iam_role.github_actions_ci.name
  policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess"
}

# Terraform Backend 접근 권한.
#
# foundation / realtime / application-batch가 같은 Terraform State Bucket을
# 사용하므로 Role 하나에서 전체 state key를 읽을 수 있게 한다.
#
# Plan 중 S3 native state lock(use_lockfile)이 .tflock 파일을
# 생성/삭제하므로 해당 최소 쓰기 권한만 허용한다.
data "aws_iam_policy_document" "github_actions_ci_state_access" {
  statement {
    sid    = "TerraformStateRead"
    effect = "Allow"

    actions = [
      "s3:GetObject",
      "s3:ListBucket",
    ]

    resources = [
      aws_s3_bucket.terraform_state.arn,
      "${aws_s3_bucket.terraform_state.arn}/*",
    ]
  }

  statement {
    sid    = "TerraformStateLockfile"
    effect = "Allow"

    actions = [
      "s3:PutObject",
      "s3:DeleteObject",
    ]

    resources = [
      "${aws_s3_bucket.terraform_state.arn}/*.tflock",
    ]
  }
}

resource "aws_iam_role_policy" "github_actions_ci_state_access" {
  name   = "${var.project_name}-ci-state-access"
  role   = aws_iam_role.github_actions_ci.id
  policy = data.aws_iam_policy_document.github_actions_ci_state_access.json
}

output "github_actions_ci_role_arn" {
  description = "GitHub Actions PR Terraform Plan Role ARN"
  value       = aws_iam_role.github_actions_ci.arn
}
