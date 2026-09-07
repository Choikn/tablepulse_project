data "terraform_remote_state" "realtime" {
  backend = "s3"

  config = {
    bucket = var.state_bucket_name
    key    = "${var.project_name}/${var.environment}/realtime/terraform.tfstate"
    region = var.aws_region
  }
}
data "aws_caller_identity" "current" {}

data "aws_partition" "current" {}

locals {
  lake_bucket_name            = data.terraform_remote_state.realtime.outputs.lake_bucket_name
  lake_bucket_arn             = data.terraform_remote_state.realtime.outputs.lake_bucket_arn
  glue_database_name          = "${var.project_name}_${var.environment}_lake"
  athena_workgroup_name       = "${var.project_name}-${var.environment}-batch"
  athena_query_results_prefix = "system/athena-query-results/"
  athena_query_results_uri    = "s3://${local.lake_bucket_name}/${local.athena_query_results_prefix}"
}

resource "aws_glue_catalog_database" "lake" {
  name        = local.glue_database_name
  description = "TABLEPULSE shared lake catalog for Historical and periodic batch workloads"
}

resource "aws_athena_workgroup" "batch" {
  name        = local.athena_workgroup_name
  description = "TABLEPULSE Historical smoke and periodic batch queries"
  state       = "ENABLED"

  configuration {
    # TRE-45 CTAS writes each baseline to its explicit gold/<dataset>/current/
    # location. Workgroup enforcement would reject CTAS external_location.
    enforce_workgroup_configuration    = false
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = local.athena_query_results_uri

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

resource "aws_iam_policy" "batch_lake_execution" {
  name        = "${var.project_name}-${var.environment}-batch-lake-execution"
  description = "Minimum lake, Glue and Athena permissions for TABLEPULSE batch execution"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListLakePrefixes"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = local.lake_bucket_arn
        Condition = {
          StringLike = {
            "s3:prefix" = [
              "bronze/*",
              "reference/*",
              "silver/*",
              "gold/*",
              "ops/*",
              "system/batch-artifacts/*",
              "system/athena-query-results/*"
            ]
          }
        }
      },
      {
        Sid      = "ReadLakeBucketLocation"
        Effect   = "Allow"
        Action   = ["s3:GetBucketLocation"]
        Resource = local.lake_bucket_arn
      },
      {
        Sid      = "ReadBronze"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${local.lake_bucket_arn}/bronze/*"
      },
      {
        Sid    = "WriteBatchProductsAndAthenaResults"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject"
        ]
        Resource = [
          "${local.lake_bucket_arn}/reference/*",
          "${local.lake_bucket_arn}/silver/*",
          "${local.lake_bucket_arn}/gold/*",
          "${local.lake_bucket_arn}/ops/*",
          "${local.lake_bucket_arn}/system/batch-artifacts/*",
          "${local.lake_bucket_arn}/system/athena-query-results/*"
        ]
      },
      {
        Sid    = "GlueCatalogAccess"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:CreateTable",
          "glue:UpdateTable",
          "glue:DeleteTable",
          "glue:GetTable",
          "glue:GetTables",
          "glue:GetPartitions",
          "glue:BatchCreatePartition",
          "glue:BatchDeletePartition",
          "glue:BatchGetPartition"
        ]
        Resource = [
          "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
          aws_glue_catalog_database.lake.arn,
          "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${aws_glue_catalog_database.lake.name}/*"
        ]
      },
      {
        Sid    = "AthenaBatchWorkgroup"
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution",
          "athena:GetQueryExecution",
          "athena:GetQueryResults",
          "athena:StopQueryExecution"
        ]
        Resource = aws_athena_workgroup.batch.arn
      }
    ]
  })
}

# ---------------------------------------------------------------------------
# TRE-26 Phase B: Silver idempotent batch pipeline
# (DynamoDB idempotency ledger -> Lambda -> Step Functions)
# ---------------------------------------------------------------------------
module "compute" {
  source = "../../modules/compute"

  project_name            = var.project_name
  environment             = var.environment
  lake_lambda_policy_arn  = aws_iam_policy.batch_lake_execution.arn
  glue_database_name      = aws_glue_catalog_database.lake.name
  lake_bucket_name        = local.lake_bucket_name
  realtime_table_arn      = data.terraform_remote_state.realtime.outputs.realtime_table_arn
  realtime_table_name     = data.terraform_remote_state.realtime.outputs.realtime_table_name
  settlement_stream_arn   = data.terraform_remote_state.realtime.outputs.settlement_stream_arn
  settlement_stream_name  = data.terraform_remote_state.realtime.outputs.settlement_stream_name
  silver_etl_image_tag    = var.silver_etl_image_tag
  periodic_gold_image_tag = var.periodic_gold_image_tag
  athena_workgroup_name   = aws_athena_workgroup.batch.name
}

module "batch" {
  source = "../../modules/batch"

  project_name                     = var.project_name
  environment                      = var.environment
  silver_etl_lambda_arn            = module.compute.silver_etl_function_arn
  periodic_gold_lambda_arn         = module.compute.periodic_gold_function_arn
  silver_batch_schedule_expression = var.silver_batch_schedule_expression
  silver_batch_schedule_timezone   = var.silver_batch_schedule_timezone
}

# TRE-32: Alarm은 batch/compute 리소스가 실제로 만들어진 뒤에야 참조할
# ARN/이름이 존재하므로 module.compute/module.batch 다음에 둔다.
module "observability" {
  source = "../../modules/observability"

  project_name                         = var.project_name
  environment                          = var.environment
  silver_etl_lambda_function_name      = module.compute.silver_etl_function_name
  silver_batch_state_machine_arn       = module.batch.state_machine_arn
  historical_rebuild_state_machine_arn = module.batch.historical_rebuild_state_machine_arn
  periodic_gold_lambda_function_name   = module.compute.periodic_gold_function_name
}
