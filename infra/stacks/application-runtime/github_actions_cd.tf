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

  # Flink CD uses this same OIDC role to publish the immutable bundle and
  # apply the realtime stack.  Keep the artifact and Terraform state scopes
  # limited to the existing realtime resources.
  statement {
    sid       = "PublishFlinkArtifact"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["${data.terraform_remote_state.realtime.outputs.lake_bucket_arn}/system/flink/artifacts/*"]
  }

  statement {
    sid    = "ReadWriteRealtimeTerraformState"
    effect = "Allow"
    actions = [
      "s3:ListBucket",
    ]
    resources = [data.terraform_remote_state.bootstrap.outputs.state_bucket_arn]
  }

  statement {
    sid     = "ReadRealtimeTerraformStateObjects"
    effect  = "Allow"
    actions = ["s3:GetObject"]
    resources = [
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/realtime/terraform.tfstate",
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/realtime/terraform.tfstate.tflock",
    ]
  }

  statement {
    sid    = "WriteRealtimeTerraformState"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:DeleteObject",
    ]
    resources = [
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/realtime/terraform.tfstate",
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/realtime/terraform.tfstate.tflock",
    ]
  }

  statement {
    sid    = "DeployManagedFlink"
    effect = "Allow"
    actions = [
      "kinesisanalytics:DescribeApplication",
      "kinesisanalytics:UpdateApplication",
      "kinesisanalytics:StartApplication",
    ]
    resources = [
      "arn:aws:kinesisanalytics:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:application/${var.project_name}-realtime",
    ]
  }

  statement {
    sid       = "PassFlinkServiceRole"
    effect    = "Allow"
    actions   = ["iam:PassRole"]
    resources = [data.aws_iam_role.realtime_flink.arn]
  }

  statement {
    sid       = "ReadRealtimeTable"
    effect    = "Allow"
    actions   = ["dynamodb:DescribeTable"]
    resources = [data.terraform_remote_state.realtime.outputs.realtime_table_arn]
  }

  statement {
    sid    = "ReadRealtimeStreams"
    effect = "Allow"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
    ]
    resources = [
      data.terraform_remote_state.realtime.outputs.kinesis_stream_arn,
      data.terraform_remote_state.realtime.outputs.settlement_stream_arn,
    ]
  }

  statement {
    sid       = "ReadRealtimeFirehose"
    effect    = "Allow"
    actions   = ["firehose:DescribeDeliveryStream"]
    resources = ["arn:aws:firehose:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:deliverystream/${data.terraform_remote_state.realtime.outputs.firehose_delivery_stream_name}"]
  }

  statement {
    sid    = "ReadFlinkRole"
    effect = "Allow"
    actions = [
      "iam:GetRole",
      "iam:GetRolePolicy",
      "iam:ListRolePolicies",
    ]
    resources = [data.aws_iam_role.realtime_flink.arn]
  }

  # CloudWatch DescribeLogGroups is not resource-scoped by the AWS API.
  statement {
    sid       = "ReadRealtimeLogs"
    effect    = "Allow"
    actions   = ["logs:DescribeLogGroups"]
    resources = ["*"]
  }
}

data "aws_iam_policy_document" "github_actions_runtime_refresh_read" {
  statement {
    sid     = "ReadRealtimeStreamTags"
    effect  = "Allow"
    actions = ["kinesis:ListTagsForStream"]
    resources = [
      data.terraform_remote_state.realtime.outputs.kinesis_stream_arn,
      data.terraform_remote_state.realtime.outputs.settlement_stream_arn,
    ]
  }

  statement {
    sid    = "ReadRealtimeTableBackups"
    effect = "Allow"
    actions = [
      "dynamodb:DescribeContinuousBackups",
      "dynamodb:DescribeTimeToLive",
    ]
    resources = [data.terraform_remote_state.realtime.outputs.realtime_table_arn]
  }

  statement {
    sid    = "ReadFlinkRoleAttachments"
    effect = "Allow"
    actions = [
      "iam:GetRole",
      "iam:GetRolePolicy",
      "iam:ListAttachedRolePolicies",
      "iam:ListRolePolicies",
    ]
    resources = [
      data.aws_iam_role.realtime_flink.arn,
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-bronze-firehose",
    ]
  }

  statement {
    sid    = "ReadRealtimeLogTags"
    effect = "Allow"
    actions = [
      "logs:ListTagsForResource",
      "logs:DescribeLogStreams",
    ]
    resources = [
      "arn:aws:logs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:log-group:/aws/kinesis-analytics/${var.project_name}-realtime",
      "arn:aws:logs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:log-group:/aws/kinesisfirehose/${var.project_name}-bronze",
    ]
  }

  statement {
    sid    = "ReadLakeConfiguration"
    effect = "Allow"
    actions = [
      "s3:GetBucketVersioning",
      "s3:GetEncryptionConfiguration",
      "s3:GetBucketPublicAccessBlock",
      "s3:GetBucketPolicy",
      "s3:GetBucketAcl",
      "s3:GetBucketCors",
      "s3:GetBucketWebsite",
      "s3:GetAccelerateConfiguration",
      "s3:GetBucketRequestPayment",
      "s3:GetBucketLogging",
      "s3:GetBucketLocation",
      "s3:GetBucketNotification",
      "s3:GetBucketOwnershipControls",
      "s3:GetBucketObjectLockConfiguration",
      "s3:GetBucketTagging",
      "s3:GetBucketLifecycleConfiguration",
      "s3:GetLifecycleConfiguration",
      "s3:GetReplicationConfiguration",
      "s3:GetBucketReplication",
      "s3:ListBucket",
    ]
    resources = [data.terraform_remote_state.realtime.outputs.lake_bucket_arn]
  }

  statement {
    sid    = "ReadMetricAlarms"
    effect = "Allow"
    actions = [
      "cloudwatch:DescribeAlarms",
      "cloudwatch:ListTagsForResource",
    ]
    resources = ["*"]
  }

  statement {
    sid       = "ReadRealtimeTableTags"
    effect    = "Allow"
    actions   = ["dynamodb:ListTagsOfResource"]
    resources = [data.terraform_remote_state.realtime.outputs.realtime_table_arn]
  }

  statement {
    sid     = "ReadRealtimeServiceTags"
    effect  = "Allow"
    actions = ["kinesisanalytics:ListTagsForResource"]
    resources = [
      "arn:aws:kinesisanalytics:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:application/${data.terraform_remote_state.realtime.outputs.flink_application_name}",
    ]
  }

  statement {
    sid     = "ReadFirehoseTags"
    effect  = "Allow"
    actions = ["firehose:ListTagsForDeliveryStream"]
    resources = [
      "arn:aws:firehose:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:deliverystream/${data.terraform_remote_state.realtime.outputs.firehose_delivery_stream_name}",
    ]
  }
}

resource "aws_iam_role_policy" "github_actions_runtime_deploy" {
  name   = "${var.project_name}-${var.environment}-github-actions-runtime-deploy"
  role   = aws_iam_role.github_actions_runtime_deploy.id
  policy = data.aws_iam_policy_document.github_actions_runtime_deploy.json
}

resource "aws_iam_role_policy" "github_actions_runtime_refresh_read" {
  name   = "${var.project_name}-${var.environment}-github-actions-runtime-refresh-read"
  role   = aws_iam_role.github_actions_runtime_deploy.id
  policy = data.aws_iam_policy_document.github_actions_runtime_refresh_read.json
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
