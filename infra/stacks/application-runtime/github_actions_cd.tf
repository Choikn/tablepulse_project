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

  # The application-runtime stack owns the inline policies below, including
  # the refresh policy attached to this deployment role.  Permit Terraform to
  # update only those policies on the roles managed by this stack; role
  # creation/deletion and trust-policy changes remain outside this workflow.
  statement {
    sid    = "ManageRuntimeInlinePolicies"
    effect = "Allow"
    actions = [
      "iam:DeleteRolePolicy",
      "iam:PutRolePolicy",
    ]
    resources = [
      module.application_runtime.task_execution_role_arn,
      module.application_runtime.backend_api_task_role_arn,
      module.application_runtime.outbox_worker_task_role_arn,
      module.application_runtime.bootstrap_task_role_arn,
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-github-actions-runtime-deploy",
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
    sid       = "ReadRealtimeStreamConsumer"
    effect    = "Allow"
    actions   = ["kinesis:DescribeStreamConsumer"]
    resources = [local.flink_events_efo_consumer_arn_pattern]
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
  # Full application-runtime refresh reads every resource in this stack.  Keep
  # these permissions read-only; mutation permissions remain limited to the
  # ECS rollout and Terraform state operations above.
  statement {
    sid    = "ReadApplicationRuntimeRoles"
    effect = "Allow"
    actions = [
      "iam:GetRole",
      "iam:GetRolePolicy",
      "iam:ListAttachedRolePolicies",
      "iam:ListInstanceProfilesForRole",
      "iam:ListRolePolicies",
    ]
    resources = concat(
      [
        module.application_runtime.task_execution_role_arn,
        module.application_runtime.backend_api_task_role_arn,
        module.application_runtime.outbox_worker_task_role_arn,
        module.application_runtime.bootstrap_task_role_arn,
        "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-github-actions-cd",
        "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-github-actions-runtime-deploy",
      ],
      [data.aws_iam_role.realtime_flink.arn],
    )
  }

  statement {
    sid    = "ReadApplicationRuntimeEcr"
    effect = "Allow"
    actions = [
      "ecr:DescribeRepositories",
      "ecr:ListTagsForResource",
    ]
    resources = [
      module.application_runtime.ecr_repository_arn,
      module.application_runtime.generator_ecr_repository_arn,
    ]
  }

  statement {
    sid    = "ReadApplicationRuntimeLogs"
    effect = "Allow"
    actions = [
      "logs:DescribeLogStreams",
      "logs:ListTagsForResource",
    ]
    resources = [
      "arn:aws:logs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:log-group:/ecs/${var.project_name}-${var.environment}/backend-api",
      "arn:aws:logs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:log-group:/ecs/${var.project_name}-${var.environment}/outbox-worker",
      "arn:aws:logs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:log-group:/ecs/${var.project_name}-${var.environment}/realtime-producer",
      "arn:aws:logs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:log-group:/ecs/${var.project_name}-${var.environment}/bootstrap",
    ]
  }

  # EC2, ELBv2, and RDS describe APIs used by the provider do not all support
  # resource-level authorization.  These statements intentionally contain no
  # mutation actions.
  statement {
    sid    = "ReadApplicationRuntimeNetwork"
    effect = "Allow"
    actions = [
      "ec2:DescribeSecurityGroups",
      "ec2:DescribeSecurityGroupRules",
      "ec2:DescribeSubnets",
      "ec2:DescribeVpcs",
      "ec2:DescribeNetworkInterfaces",
    ]
    resources = ["*"]
  }

  statement {
    sid    = "ReadApplicationRuntimeLoadBalancing"
    effect = "Allow"
    actions = [
      "elasticloadbalancing:DescribeLoadBalancers",
      "elasticloadbalancing:DescribeLoadBalancerAttributes",
      "elasticloadbalancing:DescribeListeners",
      "elasticloadbalancing:DescribeListenerAttributes",
      "elasticloadbalancing:DescribeRules",
      "elasticloadbalancing:DescribeTargetGroups",
      "elasticloadbalancing:DescribeTargetGroupAttributes",
      "elasticloadbalancing:DescribeTags",
    ]
    resources = ["*"]
  }

  statement {
    sid    = "ReadApplicationRuntimeDatabase"
    effect = "Allow"
    actions = [
      "rds:DescribeDBInstances",
      "rds:DescribeDBSubnetGroups",
      "rds:ListTagsForResource",
    ]
    resources = ["*"]
  }

  statement {
    sid    = "ReadTaskExecutionPolicy"
    effect = "Allow"
    actions = [
      "iam:GetPolicy",
      "iam:GetPolicyVersion",
    ]
    resources = [
      "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy",
    ]
  }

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

# Serving uses a customer-managed policy because IAM's 10 KB limit applies to
# the combined inline policies on a role, not only to each policy separately.
data "aws_iam_policy_document" "github_actions_serving_deploy" {
  statement {
    sid    = "ServingLambda"
    effect = "Allow"
    actions = [
      "lambda:AddPermission", "lambda:CreateFunction", "lambda:DeleteFunction",
      "lambda:GetFunction", "lambda:PublishVersion", "lambda:RemovePermission",
      "lambda:TagResource", "lambda:UntagResource", "lambda:UpdateFunctionCode",
      "lambda:UpdateFunctionConfiguration",
    ]
    resources = ["*"]
  }

  statement {
    sid    = "ServingApiGateway"
    effect = "Allow"
    actions = [
      "apigateway:DELETE", "apigateway:GET", "apigateway:PATCH",
      "apigateway:POST", "apigateway:PUT", "apigateway:TagResource",
    ]
    resources = ["*"]
  }

  statement {
    sid    = "ServingCloudFront"
    effect = "Allow"
    actions = [
      "cloudfront:CreateDistribution", "cloudfront:CreateOriginAccessControl",
      "cloudfront:DeleteDistribution", "cloudfront:DeleteOriginAccessControl",
      "cloudfront:GetDistribution", "cloudfront:GetOriginAccessControl",
      "cloudfront:ListDistributions", "cloudfront:TagResource",
      "cloudfront:UntagResource", "cloudfront:UpdateDistribution",
    ]
    resources = ["*"]
  }

  statement {
    sid    = "ServingSiteBucket"
    effect = "Allow"
    actions = [
      "s3:CreateBucket", "s3:DeleteBucket", "s3:GetBucketLocation",
      "s3:GetBucketPolicy", "s3:GetBucketPublicAccessBlock",
      "s3:GetBucketVersioning", "s3:GetEncryptionConfiguration",
      "s3:ListBucket", "s3:PutBucketPolicy", "s3:PutBucketPublicAccessBlock",
      "s3:PutBucketVersioning",
    ]
    resources = ["arn:aws:s3:::${var.project_name}-${var.environment}-store-ui"]
  }

  statement {
    sid    = "ServingIam"
    effect = "Allow"
    actions = [
      "iam:AttachRolePolicy", "iam:CreateRole", "iam:DeleteRole",
      "iam:DeleteRolePolicy", "iam:DetachRolePolicy", "iam:GetRole",
      "iam:GetRolePolicy", "iam:ListAttachedRolePolicies", "iam:ListRolePolicies",
      "iam:PutRolePolicy", "iam:TagRole", "iam:UntagRole",
    ]
    resources = [
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-serving-lambda",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-decision-lambda",
    ]
  }

  statement {
    sid     = "ServingPassRole"
    effect  = "Allow"
    actions = ["iam:PassRole"]
    resources = [
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-serving-lambda",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-decision-lambda",
    ]
  }

  statement {
    sid    = "ServingVpcLogs"
    effect = "Allow"
    actions = [
      "ec2:AuthorizeSecurityGroupIngress", "ec2:CreateSecurityGroup",
      "ec2:CreateVpcEndpoint", "ec2:DeleteSecurityGroup", "ec2:DeleteVpcEndpoints",
      "ec2:Describe*", "ec2:ModifyVpcEndpoint", "ec2:RevokeSecurityGroupIngress",
      "logs:CreateLogGroup", "logs:DeleteLogGroup", "logs:DescribeLogGroups",
      "logs:PutRetentionPolicy", "logs:TagResource",
    ]
    resources = ["*"]
  }

  statement {
    sid     = "ServingTerraformState"
    effect  = "Allow"
    actions = ["s3:DeleteObject", "s3:GetObject", "s3:PutObject"]
    resources = [
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/serving/terraform.tfstate",
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/serving/terraform.tfstate.tflock",
    ]
  }

  statement {
    sid    = "ManageServingPolicy"
    effect = "Allow"
    actions = [
      "iam:AttachRolePolicy", "iam:CreatePolicyVersion", "iam:DeletePolicyVersion",
      "iam:DeletePolicy", "iam:DetachRolePolicy", "iam:GetPolicy",
      "iam:GetPolicyVersion", "iam:ListPolicyVersions",
    ]
    resources = [
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:policy/${var.project_name}-${var.environment}-github-actions-serving-deploy",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-github-actions-runtime-deploy",
    ]
  }
}

resource "aws_iam_policy" "github_actions_serving_deploy" {
  name   = "${var.project_name}-${var.environment}-github-actions-serving-deploy"
  policy = data.aws_iam_policy_document.github_actions_serving_deploy.json
}

resource "aws_iam_role_policy_attachment" "github_actions_serving_deploy" {
  role       = aws_iam_role.github_actions_runtime_deploy.name
  policy_arn = aws_iam_policy.github_actions_serving_deploy.arn
}

resource "aws_iam_role_policy" "github_actions_runtime_refresh_read" {
  name   = "${var.project_name}-${var.environment}-github-actions-runtime-refresh-read"
  role   = aws_iam_role.github_actions_runtime_deploy.id
  policy = data.aws_iam_policy_document.github_actions_runtime_refresh_read.json
}

locals {
  frontend_s3_bucket_name   = "tablepulse-dev-store-ui"
  frontend_github_repo_name = "tablepluse-serving-UI"
  frontend_github_repo_id   = "1360787295"
}

# 프론트엔드 Repo GitHub Actions가 Assume할 IAM Role
resource "aws_iam_role" "frontend_github_actions_deploy" {
  name        = "tablepulse-frontend-github-actions-deploy"
  description = "GitHub Actions deployment role for TABLEPULSE UI"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"
        Action = "sts:AssumeRoleWithWebIdentity"

        Principal = {
          Federated = data.terraform_remote_state.bootstrap.outputs.github_actions_oidc_provider_arn
        }

        Condition = {
          StringEquals = {
            "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
            "token.actions.githubusercontent.com:sub" = "repo:${data.terraform_remote_state.bootstrap.outputs.github_org}@${data.terraform_remote_state.bootstrap.outputs.github_org_id}/${local.frontend_github_repo_name}@${local.frontend_github_repo_id}:ref:refs/heads/main"
          }
        }
      }
    ]
  })
}

# S3 업로드/삭제 + CloudFront 캐시 무효화 권한
resource "aws_iam_role_policy" "frontend_github_actions_deploy" {
  name = "tablepulse-frontend-github-actions-deploy-policy"
  role = aws_iam_role.frontend_github_actions_deploy.id

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "ListBucket"
        Effect = "Allow"
        Action = [
          "s3:ListBucket",
          "s3:GetBucketLocation"
        ]
        Resource = "arn:aws:s3:::${local.frontend_s3_bucket_name}"
      },
      {
        Sid    = "ManageObjects"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject"
        ]
        Resource = "arn:aws:s3:::${local.frontend_s3_bucket_name}/*"
      },
      {
        Sid    = "InvalidateCloudFront"
        Effect = "Allow"
        Action = [
          "cloudfront:CreateInvalidation"
        ]
        Resource = "*"
      }
    ]
  })
}
