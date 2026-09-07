locals {
  name_prefix = var.project_name
}

########################################
# Settlement 전용 Kinesis 스트림
# Batch / Targeted Settlement 이 계산한 settled_quantity / cutoff(settled_sequence) /
# settlement_version 을 Flink job 으로 전달하는 저빈도 컨트롤 신호 채널.
# 저빈도라 ON_DEMAND 는 과금 낭비 — events 스트림처럼 PROVISIONED 1 shard.
########################################

resource "aws_kinesis_stream" "settlement" {
  name             = "${local.name_prefix}-settlement-events"
  shard_count      = var.settlement_shard_count
  retention_period = 24

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
}

########################################
# Enhanced Fan-Out consumer — Flink events source
#
# events 스트림(1 shard)을 Firehose(polling)와 공유하면 shard당 GetRecords
# 5회/초 한도를 두고 경합해 Firehose가 Kinesis.Throttling을 겪는다. EFO는
# SubscribeToShard push 방식이라 그 폴링 예산을 쓰지 않아 Firehose가 폴링을
# 독점하게 된다.
#
# 런타임 register/deregister 처닝을 피하려고 컨슈머를 여기서 미리 등록하고,
# Flink job은 flink.stream.efo.registration=NONE 으로 이름/ARN만 받아 붙는다
# (flink/src/tablepulse_realtime/sources.py + config.kinesis_consumer_properties).
# IAM은 아래 ReadSourceStreams 의 "<events-stream>/*" 와일드카드가 컨슈머 ARN
# (".../consumer/<name>:<ts>") 까지 커버하므로 별도 statement 불필요.
# settlement 스트림은 저빈도 단독 컨슈머라 EFO 없이 polling 그대로 둔다.
########################################

resource "aws_kinesis_stream_consumer" "flink_events" {
  name       = "${local.name_prefix}-realtime-efo"
  stream_arn = var.kinesis_events_stream_arn
}

########################################
# DynamoDB — 재생성 가능한 Realtime Current Read Model (single-table)
#   PK/SK prefix로 dataset 구분:
#     STORE#<id> / INGREDIENT#<id>          inventory_realtime_state (settlement 값 embed)
#     STORE#<id> / SALES                    store_realtime_sales
#     STORE#<id> / MENU#<menu_id>           store_menu_realtime_sales
#     RECON#STORE#<id>#INGREDIENT#<id> / WINDOW#<ts>   reconciliation_window (B2 미확정)
# 키 계약은 docs/data-platform-storage-layout.md §9 + docs/data-processing/04 §2/§13/§14.
########################################

resource "aws_dynamodb_table" "realtime" {
  name         = "${local.name_prefix}-realtime"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "PK"
  range_key    = "SK"

  attribute {
    name = "PK"
    type = "S"
  }
  attribute {
    name = "SK"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }
}

########################################
# IAM — Managed Flink service execution role
########################################

data "aws_iam_policy_document" "flink_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["kinesisanalytics.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "flink" {
  name               = "${local.name_prefix}-realtime-flink"
  assume_role_policy = data.aws_iam_policy_document.flink_assume.json
}

data "aws_iam_policy_document" "flink" {
  statement {
    sid    = "ReadSourceStreams"
    effect = "Allow"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:DescribeStreamConsumer",
      "kinesis:GetShardIterator",
      "kinesis:GetRecords",
      "kinesis:ListShards",
      "kinesis:ListStreamConsumers",
      "kinesis:SubscribeToShard",
    ]
    resources = [
      var.kinesis_events_stream_arn,
      "${var.kinesis_events_stream_arn}/*",
      aws_kinesis_stream.settlement.arn,
      "${aws_kinesis_stream.settlement.arn}/*",
    ]
  }

  statement {
    sid    = "WriteProjectionTables"
    effect = "Allow"
    actions = [
      "dynamodb:BatchWriteItem",
      "dynamodb:DeleteItem",
      "dynamodb:DescribeTable",
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:Query",
      "dynamodb:UpdateItem",
    ]
    resources = [
      aws_dynamodb_table.realtime.arn,
      "${aws_dynamodb_table.realtime.arn}/index/*",
    ]
  }

  statement {
    sid       = "ReadAppBundle"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${var.lake_bucket_arn}/system/flink/artifacts/*"]
  }

  statement {
    sid       = "FlinkStateArtifacts"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${var.lake_bucket_arn}/system/flink/*"]
  }

  statement {
    sid       = "ListLakeBucketFlinkPrefix"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [var.lake_bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["system/flink/*"]
    }
  }

  statement {
    sid    = "DeliveryLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:DescribeLogGroups",
      "logs:DescribeLogStreams",
      "logs:PutLogEvents",
    ]
    resources = [
      aws_cloudwatch_log_group.flink.arn,
      "${aws_cloudwatch_log_group.flink.arn}:*",
    ]
  }

  statement {
    sid       = "PublishMetrics"
    effect    = "Allow"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "flink" {
  name   = "${local.name_prefix}-realtime-flink"
  role   = aws_iam_role.flink.id
  policy = data.aws_iam_policy_document.flink.json
}

########################################
# CloudWatch Logs
########################################

resource "aws_cloudwatch_log_group" "flink" {
  name              = "/aws/kinesis-analytics/${local.name_prefix}-realtime"
  retention_in_days = var.log_retention_days
}

resource "aws_cloudwatch_log_stream" "flink" {
  name           = "kinesis-analytics-log-stream"
  log_group_name = aws_cloudwatch_log_group.flink.name
}

########################################
# Managed Service for Apache Flink application
# checkpoint/savepoint 는 MSF 서비스 관리 스토리지에 저장된다. 번들 zip 만
# lake 버킷 system/flink/artifacts/ 에서 읽는다.
########################################

resource "aws_kinesisanalyticsv2_application" "realtime" {
  name                   = "${local.name_prefix}-realtime"
  runtime_environment    = var.flink_runtime_environment
  service_execution_role = aws_iam_role.flink.arn

  application_configuration {
    application_code_configuration {
      code_content {
        s3_content_location {
          bucket_arn = var.lake_bucket_arn
          file_key   = var.app_bundle_s3_key
        }
      }
      code_content_type = "ZIPFILE"
    }

    application_snapshot_configuration {
      snapshots_enabled = true
    }

    run_configuration {
      application_restore_configuration {
        application_restore_type = var.flink_application_restore_type
        snapshot_name            = var.flink_application_snapshot_name
      }

      flink_run_configuration {
        allow_non_restored_state = var.flink_allow_non_restored_state
      }
    }

    flink_application_configuration {
      checkpoint_configuration {
        configuration_type            = "CUSTOM"
        checkpointing_enabled         = true
        checkpoint_interval           = var.checkpoint_interval_ms
        min_pause_between_checkpoints = 5000
      }

      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "INFO"
        metrics_level      = "APPLICATION"
      }

      parallelism_configuration {
        configuration_type   = "CUSTOM"
        parallelism          = var.parallelism
        parallelism_per_kpu  = 1
        auto_scaling_enabled = false
      }
    }

    environment_properties {
      property_group {
        property_group_id = "tablepulse.realtime"
        property_map = {
          region             = var.aws_region
          events_stream_name = var.kinesis_events_stream_name
          # events_stream_initial_position = "TRIM_HORIZON"
          # events source는 EFO — Firehose와의 GetRecords 폴링 경합 제거.
          # 컨슈머는 Terraform이 미리 등록, job은 registration=NONE으로 attach.
          events_record_publisher  = "EFO"
          events_efo_consumer_name = aws_kinesis_stream_consumer.flink_events.name
          events_efo_consumer_arn  = aws_kinesis_stream_consumer.flink_events.arn
          settlement_stream_name   = aws_kinesis_stream.settlement.name
          table_name               = aws_dynamodb_table.realtime.name
          store_timezone           = var.store_timezone
          sequence_gap_grace_ms    = tostring(var.sequence_gap_grace_ms)
          checkpoint_interval_ms   = tostring(var.checkpoint_interval_ms)
          parallelism              = tostring(var.parallelism)
        }
      }

      property_group {
        property_group_id = "kinesis.analytics.flink.run.options"
        property_map = {
          python  = "main.py"
          jarfile = "lib/${var.kinesis_connector_jar}"
        }
      }
    }
  }

  cloudwatch_logging_options {
    log_stream_arn = aws_cloudwatch_log_stream.flink.arn
  }

  depends_on = [aws_iam_role_policy.flink]
}
