# ---------------------------------------------------------------------------
# GitHub Actions OIDC (TRE-33)
#
# PR CI에서 장기 AWS Access Key 없이 Terraform Plan을 실행한다.
#
# bootstrap은 AWS Account당 최초 구성 시 적용한다.
#
#   cd infra/bootstrap
#   export GITHUB_TOKEN="$(gh auth token)"
#   terraform init
#   terraform apply
#
# Terraform은 다음 항목까지 자동으로 구성한다.
#
# AWS
# - GitHub Actions OIDC Provider
# - Terraform Plan용 CI IAM Role
# - CI Role 권한
#
# GitHub Repository Variables
# - AWS_CI_ROLE_ARN
#
# 이 CI Role은 다음 Terraform Stack의 PR Plan에서 공통 사용한다.
#
# - foundation
# - realtime
# - application-runtime
# - application-batch
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# GitHub Actions OIDC Provider
#
# AWS Account당 하나만 생성한다.
# ---------------------------------------------------------------------------

resource "aws_iam_openid_connect_provider" "github_actions" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}


# ---------------------------------------------------------------------------
# GitHub Actions CI Trust Policy
#
# main을 대상으로 하는 Pull Request의 GitHub Actions만
# Terraform Plan Role을 Assume할 수 있다.
#
# Repository의 immutable OIDC subject를 사용한다.
#
# repo:
#   de-ai-project-team@310942235/
#   tablepulse@1349404686:
#   pull_request
# ---------------------------------------------------------------------------

data "aws_iam_policy_document" "github_actions_ci_trust" {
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
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"

      values = [
        "repo:${var.github_org}@${var.github_org_id}/${var.github_repo}@${var.github_repo_id}:pull_request",
      ]
    }
  }
}


# ---------------------------------------------------------------------------
# GitHub Actions CI Role
# ---------------------------------------------------------------------------

resource "aws_iam_role" "github_actions_ci" {
  name               = "${var.project_name}-github-actions-ci"
  assume_role_policy = data.aws_iam_policy_document.github_actions_ci_trust.json
}


# Terraform Plan에서 AWS 리소스의 현재 상태를 조회하기 위한 권한.
#
# Apply/Create/Update/Delete 용도가 아니다.

resource "aws_iam_role_policy_attachment" "github_actions_ci_readonly" {
  role       = aws_iam_role.github_actions_ci.name
  policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess"
}


# ---------------------------------------------------------------------------
# Terraform Backend Access
#
# foundation / realtime / application-runtime / application-batch가 같은 Terraform State Bucket을
# 사용하므로 CI Role 하나에서 전체 state key를 읽을 수 있게 한다.
#
# S3 native state locking(use_lockfile)은 Plan 중 .tflock object를
# 생성/삭제하므로 lockfile에 대해서만 최소 쓰기 권한을 부여한다.
# ---------------------------------------------------------------------------

data "aws_iam_policy_document" "github_actions_ci_state_access" {
  statement {
    sid    = "TerraformStateList"
    effect = "Allow"

    actions = [
      "s3:ListBucket",
    ]

    resources = [
      aws_s3_bucket.terraform_state.arn,
    ]
  }

  statement {
    sid    = "TerraformStateRead"
    effect = "Allow"

    actions = [
      "s3:GetObject",
    ]

    resources = [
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


# ---------------------------------------------------------------------------
# GitHub Actions Repository Variables
#
# Role ARN은 credential/secret이 아니라 AWS resource identifier이므로
# GitHub Actions Secret이 아닌 Variable로 관리한다.
#
# Container image CD용 AWS_CD_ROLE_ARN 및 ECR repository Variable은 ECR lifecycle을
# 소유하는 application-runtime stack에서 관리한다.
# ---------------------------------------------------------------------------

resource "github_actions_variable" "aws_ci_role_arn" {
  repository    = var.github_repo
  variable_name = "AWS_CI_ROLE_ARN"
  value         = aws_iam_role.github_actions_ci.arn
}
