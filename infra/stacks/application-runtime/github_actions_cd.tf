data "aws_iam_policy_document" "github_actions_cd_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [data.terraform_remote_state.bootstrap.outputs.github_actions_oidc_provider_arn]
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
        "repo:${data.terraform_remote_state.bootstrap.outputs.github_org}@${data.terraform_remote_state.bootstrap.outputs.github_org_id}/${data.terraform_remote_state.bootstrap.outputs.github_repo}@${data.terraform_remote_state.bootstrap.outputs.github_repo_id}:ref:refs/heads/main",
      ]
    }
  }
}

resource "aws_iam_role" "github_actions_cd" {
  name               = "${var.project_name}-${var.environment}-github-actions-cd"
  assume_role_policy = data.aws_iam_policy_document.github_actions_cd_trust.json
  tags               = local.application_tags
}

data "aws_iam_policy_document" "github_actions_cd_ecr" {
  statement {
    sid       = "EcrAuthorization"
    effect    = "Allow"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }

  statement {
    sid    = "PushRuntimeImages"
    effect = "Allow"
    actions = [
      "ecr:BatchCheckLayerAvailability",
      "ecr:CompleteLayerUpload",
      "ecr:InitiateLayerUpload",
      "ecr:PutImage",
      "ecr:UploadLayerPart",
    ]
    resources = [
      module.application_runtime.ecr_repository_arn,
      module.application_runtime.generator_ecr_repository_arn,
    ]
  }
}

resource "aws_iam_role_policy" "github_actions_cd_ecr" {
  name   = "${var.project_name}-${var.environment}-github-actions-cd-ecr-push"
  role   = aws_iam_role.github_actions_cd.id
  policy = data.aws_iam_policy_document.github_actions_cd_ecr.json
}

resource "github_actions_variable" "aws_cd_role_arn" {
  repository    = data.terraform_remote_state.bootstrap.outputs.github_repo
  variable_name = "AWS_CD_ROLE_ARN"
  value         = aws_iam_role.github_actions_cd.arn
}

resource "github_actions_variable" "ecr_backend_repository" {
  repository    = data.terraform_remote_state.bootstrap.outputs.github_repo
  variable_name = "ECR_BACKEND_REPOSITORY"
  value         = module.application_runtime.ecr_repository_name
}

resource "github_actions_variable" "ecr_generator_repository" {
  repository    = data.terraform_remote_state.bootstrap.outputs.github_repo
  variable_name = "ECR_GENERATOR_REPOSITORY"
  value         = module.application_runtime.generator_ecr_repository_name
}
