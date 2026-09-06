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

# Image publication and ECS rollout intentionally use separate roles.  The
# publisher can only write immutable images, while this role can update only
# the task definitions and services owned by this stack through Terraform.
resource "aws_iam_role" "github_actions_runtime_deploy" {
  name               = "${var.project_name}-${var.environment}-github-actions-runtime-deploy"
  assume_role_policy = data.aws_iam_policy_document.github_actions_cd_trust.json
  tags               = local.application_tags
}

data "aws_iam_policy_document" "github_actions_runtime_deploy" {
  statement {
    sid    = "EcsTaskDefinitionDeployment"
    effect = "Allow"
    actions = [
      "ecs:RegisterTaskDefinition",
      "ecs:DeregisterTaskDefinition",
      "ecs:TagResource",
    ]
    resources = ["*"]
  }

  statement {
    sid    = "EcsDeploymentRead"
    effect = "Allow"
    actions = [
      "ecs:DescribeClusters",
      "ecs:DescribeServices",
      "ecs:DescribeTaskDefinition",
      "ecs:ListTagsForResource",
    ]
    resources = ["*"]
  }

  statement {
    sid     = "UpdateApplicationServices"
    effect  = "Allow"
    actions = ["ecs:UpdateService"]
    resources = [
      "arn:aws:ecs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:service/${module.application_runtime.ecs_cluster_name}/${module.application_runtime.backend_api_service_name}",
      "arn:aws:ecs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:service/${module.application_runtime.ecs_cluster_name}/${module.application_runtime.outbox_worker_service_name}",
      "arn:aws:ecs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:service/${module.application_runtime.ecs_cluster_name}/${var.project_name}-${var.environment}-realtime-producer",
    ]
  }

  statement {
    sid     = "PassExistingRuntimeRoles"
    effect  = "Allow"
    actions = ["iam:PassRole"]
    resources = [
      module.application_runtime.task_execution_role_arn,
      module.application_runtime.backend_api_task_role_arn,
      module.application_runtime.outbox_worker_task_role_arn,
      module.application_runtime.bootstrap_task_role_arn,
    ]
  }

  # Terraform reads all stack states, but this deployment workflow may mutate
  # only the application-runtime state object and its native S3 lockfile.
  statement {
    sid       = "ReadTerraformStates"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [data.terraform_remote_state.bootstrap.outputs.state_bucket_arn]
  }

  statement {
    sid       = "ReadTerraformStateObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/*"]
  }

  statement {
    sid    = "WriteApplicationRuntimeState"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:DeleteObject",
    ]
    resources = [
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/application-runtime/terraform.tfstate",
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/application-runtime/terraform.tfstate.tflock",
    ]
  }
}

resource "aws_iam_role_policy" "github_actions_runtime_deploy" {
  name   = "${var.project_name}-${var.environment}-github-actions-runtime-deploy"
  role   = aws_iam_role.github_actions_runtime_deploy.id
  policy = data.aws_iam_policy_document.github_actions_runtime_deploy.json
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

resource "github_actions_variable" "aws_runtime_deploy_role_arn" {
  repository    = data.terraform_remote_state.bootstrap.outputs.github_repo
  variable_name = "AWS_RUNTIME_DEPLOY_ROLE_ARN"
  value         = aws_iam_role.github_actions_runtime_deploy.arn
}
