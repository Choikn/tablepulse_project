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
    sid    = "WriteTerraformStates"
    effect = "Allow"

    actions = [
      "s3:PutObject",
      "s3:DeleteObject",
    ]

    resources = [
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/application-runtime/terraform.tfstate",
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/application-runtime/terraform.tfstate.tflock",
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/realtime/terraform.tfstate",
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/realtime/terraform.tfstate.tflock",
    ]
  }

  statement {
    sid    = "PublishFlinkArtifact"
    effect = "Allow"

    actions = [
      "s3:GetObject",
      "s3:PutObject",
    ]

    resources = [
      "${data.terraform_remote_state.realtime.outputs.lake_bucket_arn}/system/flink/artifacts/*",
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
    sid     = "PassFlinkServiceRole"
    effect  = "Allow"
    actions = ["iam:PassRole"]

    resources = [
      data.aws_iam_role.realtime_flink.arn,
    ]
  }
}

data "aws_iam_policy_document" "github_actions_serving_deploy" {
  statement {
    sid    = "ServingLambda"
    effect = "Allow"

    actions = [
      "lambda:AddPermission",
      "lambda:CreateFunction",
      "lambda:DeleteFunction",
      "lambda:PublishVersion",
      "lambda:RemovePermission",
      "lambda:TagResource",
      "lambda:UntagResource",
      "lambda:UpdateFunctionCode",
      "lambda:UpdateFunctionConfiguration",
    ]

    resources = ["*"]
  }

  statement {
    sid    = "ServingApiGateway"
    effect = "Allow"

    actions = [
      "apigateway:DELETE",
      "apigateway:PATCH",
      "apigateway:POST",
      "apigateway:PUT",
      "apigateway:TagResource",
    ]

    resources = ["*"]
  }

  statement {
    sid    = "ServingCloudFront"
    effect = "Allow"

    actions = [
      "cloudfront:CreateDistribution",
      "cloudfront:CreateOriginAccessControl",
      "cloudfront:DeleteDistribution",
      "cloudfront:DeleteOriginAccessControl",
      "cloudfront:TagResource",
      "cloudfront:UntagResource",
      "cloudfront:UpdateDistribution",
    ]

    resources = ["*"]
  }

  statement {
    sid    = "ServingSiteBucket"
    effect = "Allow"

    actions = [
      "s3:CreateBucket",
      "s3:DeleteBucket",
      "s3:PutBucketPolicy",
      "s3:PutBucketPublicAccessBlock",
      "s3:PutBucketVersioning",
    ]

    resources = [
      "arn:aws:s3:::${var.project_name}-${var.environment}-store-ui",
    ]
  }

  statement {
    sid    = "ServingIam"
    effect = "Allow"

    actions = [
      "iam:AttachRolePolicy",
      "iam:CreateRole",
      "iam:DeleteRole",
      "iam:DeleteRolePolicy",
      "iam:DetachRolePolicy",
      "iam:PutRolePolicy",
      "iam:TagRole",
      "iam:UntagRole",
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
      "ec2:AuthorizeSecurityGroupIngress",
      "ec2:CreateSecurityGroup",
      "ec2:CreateVpcEndpoint",
      "ec2:DeleteSecurityGroup",
      "ec2:DeleteVpcEndpoints",
      "ec2:ModifyVpcEndpoint",
      "ec2:RevokeSecurityGroupIngress",
      "logs:CreateLogGroup",
      "logs:DeleteLogGroup",
      "logs:PutRetentionPolicy",
      "logs:TagResource",
    ]

    resources = ["*"]
  }

  statement {
    sid    = "ServingTerraformState"
    effect = "Allow"

    actions = [
      "s3:DeleteObject",
      "s3:PutObject",
    ]

    resources = [
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/serving/terraform.tfstate",
      "${data.terraform_remote_state.bootstrap.outputs.state_bucket_arn}/${var.project_name}/${var.environment}/serving/terraform.tfstate.tflock",
    ]
  }

  statement {
    sid    = "ManageServingPolicy"
    effect = "Allow"

    actions = [
      "iam:AttachRolePolicy",
      "iam:CreatePolicyVersion",
      "iam:DeletePolicyVersion",
      "iam:DeletePolicy",
      "iam:DetachRolePolicy",
    ]

    resources = [
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:policy/${var.project_name}-${var.environment}-github-actions-serving-deploy",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-github-actions-runtime-deploy",
    ]
  }
}

data "aws_iam_policy_document" "github_actions_runtime_refresh_read" {
  statement {
    sid    = "ReadEcsDeployment"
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
    sid    = "ReadApplicationRuntimeRoles"
    effect = "Allow"

    actions = [
      "iam:GetRole",
      "iam:GetRolePolicy",
      "iam:ListAttachedRolePolicies",
      "iam:ListInstanceProfilesForRole",
      "iam:ListRolePolicies",
    ]

    resources = [
      module.application_runtime.task_execution_role_arn,
      module.application_runtime.backend_api_task_role_arn,
      module.application_runtime.outbox_worker_task_role_arn,
      module.application_runtime.bootstrap_task_role_arn,
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-github-actions-cd",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-github-actions-runtime-deploy",
    ]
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

  statement {
    sid       = "ReadLogGroups"
    effect    = "Allow"
    actions   = ["logs:DescribeLogGroups"]
    resources = ["*"]
  }

  statement {
    sid    = "ReadApplicationRuntimeNetwork"
    effect = "Allow"

    actions = [
      "ec2:DescribeSecurityGroups",
      "ec2:DescribeSecurityGroupRules",
      "ec2:DescribeSubnets",
      "ec2:DescribeVpcs",
      "ec2:DescribeNetworkInterfaces",
      "ec2:DescribeVpcEndpoints",
      "ec2:DescribeRouteTables",
      "ec2:DescribePrefixLists",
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
    sid    = "ReadGithubActionsManagedPolicies"
    effect = "Allow"

    actions = [
      "iam:GetPolicy",
      "iam:GetPolicyVersion",
      "iam:ListPolicyVersions",
    ]

    resources = [
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:policy/${var.project_name}-${var.environment}-github-actions-runtime-deploy",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:policy/${var.project_name}-${var.environment}-github-actions-serving-deploy",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:policy/${var.project_name}-${var.environment}-github-actions-runtime-refresh-read",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:policy/${var.project_name}-${var.environment}-github-actions-realtime-refresh-read",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:policy/${var.project_name}-${var.environment}-github-actions-serving-refresh-read",
    ]
  }

  statement {
    sid    = "ReadFrontendGithubActionsRole"
    effect = "Allow"

    actions = [
      "iam:GetRole",
      "iam:GetRolePolicy",
      "iam:ListAttachedRolePolicies",
      "iam:ListInstanceProfilesForRole",
      "iam:ListRolePolicies",
    ]

    resources = [
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/tablepulse-frontend-github-actions-deploy",
    ]
  }

}

data "aws_iam_policy_document" "github_actions_realtime_refresh_read" {
  statement {
    sid    = "ReadRealtimeStreams"
    effect = "Allow"

    actions = [
      "kinesis:DescribeStreamSummary",
      "kinesis:DescribeStreamConsumer",
      "kinesis:RegisterStreamConsumer",
      "kinesis:DeregisterStreamConsumer",
      "kinesis:ListStreamConsumers",
      "kinesis:ListTagsForResource",
      "kinesis:TagResource",
      "kinesis:UntagResource",
    ]

    resources = [
      data.terraform_remote_state.realtime.outputs.kinesis_stream_arn,
      data.terraform_remote_state.realtime.outputs.settlement_stream_arn,
    ]
  }

  statement {
    sid     = "ReadRealtimeStreamConsumer"
    effect  = "Allow"
    actions = ["kinesis:DescribeStreamConsumer"]

    resources = [
      local.flink_events_efo_consumer_arn_pattern,
    ]
  }

  statement {
    sid    = "ReadRealtimeTable"
    effect = "Allow"

    actions = [
      "dynamodb:DescribeTable",
      "dynamodb:DescribeContinuousBackups",
      "dynamodb:DescribeTimeToLive",
      "dynamodb:ListTagsOfResource",
    ]

    resources = [
      data.terraform_remote_state.realtime.outputs.realtime_table_arn,
    ]
  }

  statement {
    sid    = "ReadRealtimeFirehose"
    effect = "Allow"

    actions = [
      "firehose:DescribeDeliveryStream",
      "firehose:ListTagsForDeliveryStream",
    ]

    resources = [
      "arn:aws:firehose:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:deliverystream/${data.terraform_remote_state.realtime.outputs.firehose_delivery_stream_name}",
    ]
  }

  statement {
    sid    = "ReadFlinkRoles"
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
    sid    = "ReadRealtimeLogs"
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
      "s3:GetBucketCORS",
      "s3:GetBucketWebsite",
      "s3:GetAccelerateConfiguration",
      "s3:GetBucketRequestPayment",
      "s3:GetBucketLogging",
      "s3:GetBucketLocation",
      "s3:GetBucketNotification",
      "s3:GetBucketOwnershipControls",
      "s3:GetBucketObjectLockConfiguration",
      "s3:GetBucketTagging",
      "s3:GetLifecycleConfiguration",
      "s3:GetReplicationConfiguration",
      "s3:ListBucket",
    ]

    resources = [
      data.terraform_remote_state.realtime.outputs.lake_bucket_arn,
    ]
  }

  statement {
    sid     = "ReadRealtimeServiceTags"
    effect  = "Allow"
    actions = ["kinesisanalytics:ListTagsForResource"]

    resources = [
      "arn:aws:kinesisanalytics:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:application/${data.terraform_remote_state.realtime.outputs.flink_application_name}",
    ]
  }
}

data "aws_iam_policy_document" "github_actions_serving_refresh_read" {
  statement {
    sid    = "ReadServingS3"
    effect = "Allow"

    actions = [
      "s3:GetBucketAcl",
      "s3:GetBucketCORS",
      "s3:GetBucketLocation",
      "s3:GetBucketPolicy",
      "s3:GetBucketTagging",
      "s3:GetBucketVersioning",
      "s3:GetBucketWebsite",
      "s3:GetEncryptionConfiguration",
      "s3:GetBucketPublicAccessBlock",
      "s3:GetAccelerateConfiguration",
      "s3:GetBucketRequestPayment",
      "s3:GetBucketLogging",
      "s3:GetBucketLifecycleConfiguration",
      "s3:GetLifecycleConfiguration",
      "s3:GetReplicationConfiguration",
      "s3:GetBucketNotification",
      "s3:GetBucketOwnershipControls",
      "s3:GetBucketObjectLockConfiguration",
      "s3:ListBucket",
    ]

    resources = [
      "arn:aws:s3:::${var.project_name}-${var.environment}-store-ui",
    ]
  }

  statement {
    sid    = "ReadServingIamRoles"
    effect = "Allow"

    actions = [
      "iam:GetRole",
      "iam:GetRolePolicy",
      "iam:ListAttachedRolePolicies",
      "iam:ListRolePolicies",
      "iam:ListInstanceProfilesForRole",
    ]

    resources = [
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-serving-lambda",
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:role/${var.project_name}-${var.environment}-decision-lambda",
    ]
  }

  statement {
    sid    = "ReadServingManagedPolicy"
    effect = "Allow"

    actions = [
      "iam:GetPolicy",
      "iam:GetPolicyVersion",
      "iam:ListPolicyVersions",
    ]

    resources = [
      "arn:aws:iam::${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:policy/${var.project_name}-${var.environment}-github-actions-serving-deploy",
    ]
  }

  statement {
    sid    = "ReadServingLambda"
    effect = "Allow"

    actions = [
      "lambda:GetFunction",
      "lambda:GetFunctionConfiguration",
      "lambda:GetFunctionCodeSigningConfig",
      "lambda:GetPolicy",
      "lambda:ListTags",
      "lambda:ListVersionsByFunction",
    ]

    resources = [
      "arn:aws:lambda:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:function:${var.project_name}-${var.environment}-store-*",
    ]
  }

  statement {
    sid    = "ReadServingLogs"
    effect = "Allow"

    actions = [
      "logs:ListTagsForResource",
      "logs:DescribeLogStreams",
    ]

    resources = [
      "arn:aws:logs:${var.aws_region}:${data.terraform_remote_state.bootstrap.outputs.aws_account_id}:log-group:/aws/lambda/${var.project_name}-${var.environment}-store-*",
    ]
  }

  statement {
    sid       = "ReadServingApiGateway"
    effect    = "Allow"
    actions   = ["apigateway:GET"]
    resources = ["*"]
  }

  statement {
    sid    = "ReadServingCloudFront"
    effect = "Allow"

    actions = [
      "cloudfront:GetDistribution",
      "cloudfront:GetDistributionConfig",
      "cloudfront:GetOriginAccessControl",
      "cloudfront:GetOriginAccessControlConfig",
      "cloudfront:ListDistributions",
      "cloudfront:ListOriginAccessControls",
      "cloudfront:ListTagsForResource",
    ]

    resources = ["*"]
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
}

resource "aws_iam_policy" "github_actions_serving_deploy" {
  name   = "${var.project_name}-${var.environment}-github-actions-serving-deploy"
  policy = data.aws_iam_policy_document.github_actions_serving_deploy.json
}

resource "aws_iam_role_policy_attachment" "github_actions_serving_deploy" {
  role       = aws_iam_role.github_actions_runtime_deploy.name
  policy_arn = aws_iam_policy.github_actions_serving_deploy.arn
}

resource "aws_iam_policy" "github_actions_runtime_refresh_read" {
  name = "${var.project_name}-${var.environment}-github-actions-runtime-refresh-read"

  policy = data.aws_iam_policy_document.github_actions_runtime_refresh_read.json
}

resource "aws_iam_role_policy_attachment" "github_actions_runtime_refresh_read" {
  role       = aws_iam_role.github_actions_runtime_deploy.name
  policy_arn = aws_iam_policy.github_actions_runtime_refresh_read.arn
}

resource "aws_iam_policy" "github_actions_realtime_refresh_read" {
  name = "${var.project_name}-${var.environment}-github-actions-realtime-refresh-read"

  policy = data.aws_iam_policy_document.github_actions_realtime_refresh_read.json
}

resource "aws_iam_role_policy_attachment" "github_actions_realtime_refresh_read" {
  role       = aws_iam_role.github_actions_runtime_deploy.name
  policy_arn = aws_iam_policy.github_actions_realtime_refresh_read.arn
}

resource "aws_iam_policy" "github_actions_serving_refresh_read" {
  name = "${var.project_name}-${var.environment}-github-actions-serving-refresh-read"

  policy = data.aws_iam_policy_document.github_actions_serving_refresh_read.json
}

resource "aws_iam_role_policy_attachment" "github_actions_serving_refresh_read" {
  role       = aws_iam_role.github_actions_runtime_deploy.name
  policy_arn = aws_iam_policy.github_actions_serving_refresh_read.arn
}

resource "aws_iam_policy" "github_actions_runtime_deploy" {
  name   = "${var.project_name}-${var.environment}-github-actions-runtime-deploy"
  policy = data.aws_iam_policy_document.github_actions_runtime_deploy.json
}

resource "aws_iam_role_policy_attachment" "github_actions_runtime_deploy" {
  role       = aws_iam_role.github_actions_runtime_deploy.name
  policy_arn = aws_iam_policy.github_actions_runtime_deploy.arn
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
