locals {
  name_prefix = "${var.project_name}-${var.environment}"

  bronze_table_name  = "bronze_events"
  state_machine_name = "${local.name_prefix}-targeted-settlement"
  state_machine_arn  = "arn:${data.aws_partition.current.partition}:states:${var.aws_region}:${data.aws_caller_identity.current.account_id}:stateMachine:${local.state_machine_name}"

  athena_workgroup_arn = "arn:${data.aws_partition.current.partition}:athena:${var.aws_region}:${data.aws_caller_identity.current.account_id}:workgroup/${var.athena_workgroup_name}"

  glue_catalog_arn  = "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog"
  glue_database_arn = "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/${var.glue_database_name}"
  glue_table_arn    = "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${var.glue_database_name}/*"

  lambda_env = {
    LAKE_BUCKET              = var.lake_bucket_name
    GLUE_DATABASE            = var.glue_database_name
    BRONZE_TABLE             = local.bronze_table_name
    ATHENA_WORKGROUP         = var.athena_workgroup_name
    ATHENA_OUTPUT_URI        = var.athena_query_results_uri
    RECON_TABLE_NAME         = var.realtime_table_name
    SETTLEMENT_STREAM_NAME   = var.settlement_stream_name
    RECON_TARGET_LAG_MINUTES = tostring(var.recon_target_lag_minutes)
    TARGETED_LOOKBACK_DAYS   = tostring(var.targeted_lookback_days)
  }
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

########################################
# Bronze Athena External Table
# S3 bronze/ 위의 NDJSON. partition projection이라 Crawler/MSCK 불필요.
# 파티션 컬럼 part_event_type / part_source 는 최상위 JSON 컬럼 event_type / source
# 와 이름 충돌을 피하려고 접두어를 붙였고 storage.location.template 로 실제 경로
# 세그먼트에 매핑한다. 시간 파티션(year/month/day/hour)은 Firehose custom_time_zone
# = Asia/Seoul 때문에 KST wall-clock이다 — Lambda가 UTC 윈도우를 KST로 변환해 prune.
########################################

resource "aws_glue_catalog_table" "bronze_events" {
  database_name = var.glue_database_name
  name          = local.bronze_table_name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                            = "TRUE"
    classification                      = "json"
    "projection.enabled"                = "true"
    "projection.part_event_type.type"   = "enum"
    "projection.part_event_type.values" = "order_created,inventory_consumed,inventory_received,purchase_order_created"
    "projection.part_source.type"       = "enum"
    "projection.part_source.values"     = "realtime"
    "projection.year.type"              = "integer"
    "projection.year.range"             = "2026,2100"
    "projection.year.digits"            = "4"
    "projection.month.type"             = "integer"
    "projection.month.range"            = "1,12"
    "projection.month.digits"           = "2"
    "projection.day.type"               = "integer"
    "projection.day.range"              = "1,31"
    "projection.day.digits"             = "2"
    "projection.hour.type"              = "integer"
    "projection.hour.range"             = "0,23"
    "projection.hour.digits"            = "2"
    "storage.location.template"         = "s3://${var.lake_bucket_name}/bronze/event_type=$${part_event_type}/source=$${part_source}/year=$${year}/month=$${month}/day=$${day}/hour=$${hour}/"
  }

  storage_descriptor {
    location      = "s3://${var.lake_bucket_name}/bronze/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters = {
        "case.insensitive"      = "true"
        "ignore.malformed.json" = "true"
        "dots.in.keys"          = "false"
      }
    }

    dynamic "columns" {
      for_each = [
        "schema_version", "event_id", "event_type", "domain",
        "source", "occurred_at", "run_id", "ingested_at", "data",
      ]
      content {
        name = columns.value
        type = "string"
      }
    }
  }

  dynamic "partition_keys" {
    for_each = ["part_event_type", "part_source", "year", "month", "day", "hour"]
    content {
      name = partition_keys.value
      type = "string"
    }
  }
}

########################################
# Lambda 패키지 (boto3만 사용 → 의존성 zip 없음)
########################################

data "archive_file" "lambda" {
  type        = "zip"
  source_dir  = "${path.module}/src"
  output_path = "${path.module}/build/recon_lambda.zip"
}

########################################
# Lambda 공용 실행 role
# detect / compute_correction / reverify 가 공유한다. 권한 합집합이지만 모듈
# 경계가 좁고(내부 DQ 파이프라인) application-batch 의 batch_lake_execution 패턴을
# 그대로 따른다.
########################################

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda" {
  name               = "${local.name_prefix}-reconciliation-lambda"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

data "aws_iam_policy_document" "lambda" {
  statement {
    sid       = "ListLakePrefixes"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [var.lake_bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["bronze/*", "ops/*", "system/athena-query-results/*"]
    }
  }

  statement {
    sid       = "ReadBronze"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.lake_bucket_arn}/bronze/*"]
  }

  # Athena는 쿼리 결과 OutputLocation 버킷을 GetBucketLocation으로 검증한다.
  # 이게 없으면 StartQueryExecution이 "Unable to verify/create output bucket"으로 실패.
  statement {
    sid       = "AthenaOutputBucketVerify"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation"]
    resources = [var.lake_bucket_arn]
  }

  statement {
    sid    = "WriteOpsAndAthenaResults"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
    ]
    resources = [
      "${var.lake_bucket_arn}/ops/*",
      "${var.lake_bucket_arn}/system/athena-query-results/*",
    ]
  }

  statement {
    sid    = "AthenaWorkgroup"
    effect = "Allow"
    actions = [
      "athena:StartQueryExecution",
      "athena:GetQueryExecution",
      "athena:GetQueryResults",
      "athena:StopQueryExecution",
    ]
    resources = [local.athena_workgroup_arn]
  }

  statement {
    sid    = "GlueCatalogRead"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetDatabases",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartition",
      "glue:GetPartitions",
      "glue:BatchGetPartition",
    ]
    resources = [
      local.glue_catalog_arn,
      local.glue_database_arn,
      local.glue_table_arn,
    ]
  }

  statement {
    sid    = "ReadRealtimeReconRows"
    effect = "Allow"
    actions = [
      "dynamodb:GetItem",
      "dynamodb:Query",
      "dynamodb:Scan",
    ]
    resources = [
      var.realtime_table_arn,
      "${var.realtime_table_arn}/index/*",
    ]
  }

  statement {
    sid       = "PublishSettlement"
    effect    = "Allow"
    actions   = ["kinesis:PutRecord", "kinesis:PutRecords", "kinesis:DescribeStream"]
    resources = [var.settlement_stream_arn]
  }

  statement {
    sid       = "StartTargetedSettlement"
    effect    = "Allow"
    actions   = ["states:StartExecution"]
    resources = [local.state_machine_arn]
  }
}

resource "aws_iam_role_policy" "lambda" {
  name   = "${local.name_prefix}-reconciliation-lambda"
  role   = aws_iam_role.lambda.id
  policy = data.aws_iam_policy_document.lambda.json
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

########################################
# Lambda 함수 3개 (같은 zip, 다른 handler)
########################################

resource "aws_cloudwatch_log_group" "lambda" {
  for_each          = toset(["detect", "compute-correction", "reverify"])
  name              = "/aws/lambda/${local.name_prefix}-recon-${each.key}"
  retention_in_days = var.log_retention_days
}

resource "aws_lambda_function" "detect" {
  function_name    = "${local.name_prefix}-recon-detect"
  role             = aws_iam_role.lambda.arn
  runtime          = var.lambda_runtime
  handler          = "handler_detect.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 300
  memory_size      = 256

  environment {
    variables = merge(local.lambda_env, {
      STATE_MACHINE_ARN = local.state_machine_arn
    })
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda["detect"].name
  }

  depends_on = [aws_iam_role_policy.lambda]
}

resource "aws_lambda_function" "compute_correction" {
  function_name    = "${local.name_prefix}-recon-compute-correction"
  role             = aws_iam_role.lambda.arn
  runtime          = var.lambda_runtime
  handler          = "handler_compute_correction.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 300
  memory_size      = 256

  environment {
    variables = local.lambda_env
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda["compute-correction"].name
  }

  depends_on = [aws_iam_role_policy.lambda]
}

resource "aws_lambda_function" "reverify" {
  function_name    = "${local.name_prefix}-recon-reverify"
  role             = aws_iam_role.lambda.arn
  runtime          = var.lambda_runtime
  handler          = "handler_reverify.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 120
  memory_size      = 256

  environment {
    variables = local.lambda_env
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda["reverify"].name
  }

  depends_on = [aws_iam_role_policy.lambda]
}

########################################
# Step Functions — Targeted Settlement + 재검증
########################################

resource "aws_cloudwatch_log_group" "sfn" {
  name              = "/aws/states/${local.state_machine_name}"
  retention_in_days = var.log_retention_days
}

data "aws_iam_policy_document" "sfn_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "sfn" {
  name               = "${local.name_prefix}-targeted-settlement"
  assume_role_policy = data.aws_iam_policy_document.sfn_assume.json
}

data "aws_iam_policy_document" "sfn" {
  statement {
    sid     = "InvokeReconLambdas"
    effect  = "Allow"
    actions = ["lambda:InvokeFunction"]
    resources = [
      aws_lambda_function.compute_correction.arn,
      aws_lambda_function.reverify.arn,
    ]
  }

  statement {
    sid    = "DeliverLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogDelivery",
      "logs:GetLogDelivery",
      "logs:UpdateLogDelivery",
      "logs:DeleteLogDelivery",
      "logs:ListLogDeliveries",
      "logs:PutResourcePolicy",
      "logs:DescribeResourcePolicies",
      "logs:DescribeLogGroups",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "sfn" {
  name   = "${local.name_prefix}-targeted-settlement"
  role   = aws_iam_role.sfn.id
  policy = data.aws_iam_policy_document.sfn.json
}

resource "aws_sfn_state_machine" "targeted_settlement" {
  name     = local.state_machine_name
  role_arn = aws_iam_role.sfn.arn

  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.sfn.arn}:*"
    include_execution_data = true
    level                  = "ALL"
  }

  definition = jsonencode({
    Comment = "TRE-29 Targeted Settlement: 재계산 → Settlement 발행 → Flink 반영 대기 → 재검증"
    StartAt = "ComputeCorrection"
    States = {
      ComputeCorrection = {
        Type     = "Task"
        Resource = "arn:${data.aws_partition.current.partition}:states:::lambda:invoke"
        Parameters = {
          FunctionName = aws_lambda_function.compute_correction.arn
          "Payload.$"  = "$"
        }
        OutputPath = "$.Payload"
        Retry = [{
          ErrorEquals     = ["States.ALL"]
          IntervalSeconds = 5
          MaxAttempts     = 2
          BackoffRate     = 2.0
        }]
        Next = "SettledChoice"
      }
      SettledChoice = {
        Type = "Choice"
        Choices = [{
          Variable      = "$.settled"
          BooleanEquals = true
          Next          = "WaitForFlink"
        }]
        Default = "UnresolvedGap"
      }
      WaitForFlink = {
        Type    = "Wait"
        Seconds = var.sfn_wait_seconds
        Next    = "ReVerify"
      }
      ReVerify = {
        Type     = "Task"
        Resource = "arn:${data.aws_partition.current.partition}:states:::lambda:invoke"
        Parameters = {
          FunctionName = aws_lambda_function.reverify.arn
          "Payload.$"  = "$"
        }
        OutputPath = "$.Payload"
        Retry = [{
          ErrorEquals     = ["States.ALL"]
          IntervalSeconds = 5
          MaxAttempts     = 2
          BackoffRate     = 2.0
        }]
        Next = "ResolvedChoice"
      }
      ResolvedChoice = {
        Type = "Choice"
        Choices = [{
          Variable      = "$.resolved"
          BooleanEquals = true
          Next          = "Resolved"
        }]
        Default = "NotResolved"
      }
      Resolved = {
        Type = "Succeed"
      }
      UnresolvedGap = {
        Type  = "Fail"
        Error = "UnresolvedGap"
        Cause = "safe contiguous cutoff를 전진할 수 없음 — anomaly escalate=true 기록됨"
      }
      NotResolved = {
        Type  = "Fail"
        Error = "SettlementNotApplied"
        Cause = "Wait 후에도 Flink projection이 새 settled_sequence/version에 도달하지 않음"
      }
    }
  })
}

########################################
# EventBridge Scheduler — 5분마다 detect
########################################

data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${local.name_prefix}-recon-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

data "aws_iam_policy_document" "scheduler" {
  statement {
    effect    = "Allow"
    actions   = ["lambda:InvokeFunction"]
    resources = [aws_lambda_function.detect.arn]
  }
}

resource "aws_iam_role_policy" "scheduler" {
  name   = "${local.name_prefix}-recon-scheduler"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler.json
}

resource "aws_scheduler_schedule" "recon_5m" {
  name       = "${local.name_prefix}-recon-5m"
  group_name = "default"
  state      = var.schedule_state # DISABLED (dev 환경에서만 ENABLED)

  flexible_time_window {
    mode = "OFF"
  }

  schedule_expression          = var.schedule_expression
  schedule_expression_timezone = "UTC"

  target {
    arn      = aws_lambda_function.detect.arn
    role_arn = aws_iam_role.scheduler.arn

    retry_policy {
      maximum_retry_attempts = 0
    }
  }
}
