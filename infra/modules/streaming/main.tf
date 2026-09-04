locals {
  name_prefix = var.project_name
}

########################################
# Kinesis Data Streams — durable 이벤트 전송 경로
########################################

resource "aws_kinesis_stream" "events" {
  name             = "${local.name_prefix}-restaurant-events"
  shard_count      = var.kinesis_shard_count
  retention_period = var.kinesis_retention_hours

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
}

########################################
# Firehose delivery stream — Kinesis → S3 Bronze (raw passthrough)
# 검증/변환 Lambda 없음. event_type 파티셔닝은 Firehose 내장 inline jq 파싱으로,
# NDJSON 개행은 AppendDelimiterToRecord processor로 처리한다.
# 필수필드/schema_version 검증과 bronze_invalid 분리는 Job#1(Bronze→Silver)로 이관.
########################################

data "aws_iam_policy_document" "firehose_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["firehose.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "firehose" {
  name               = "${local.name_prefix}-bronze-firehose"
  assume_role_policy = data.aws_iam_policy_document.firehose_assume.json
}

resource "aws_cloudwatch_log_group" "firehose" {
  name              = "/aws/kinesisfirehose/${local.name_prefix}-bronze"
  retention_in_days = var.log_retention_days
}

resource "aws_cloudwatch_log_stream" "firehose_s3" {
  name           = "S3Delivery"
  log_group_name = aws_cloudwatch_log_group.firehose.name
}

data "aws_iam_policy_document" "firehose" {
  statement {
    sid    = "ReadSourceStream"
    effect = "Allow"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:GetShardIterator",
      "kinesis:GetRecords",
      "kinesis:ListShards",
    ]
    resources = [aws_kinesis_stream.events.arn]
  }

  statement {
    sid    = "WriteLakeBucket"
    effect = "Allow"
    actions = [
      "s3:AbortMultipartUpload",
      "s3:GetBucketLocation",
      "s3:GetObject",
      "s3:ListBucket",
      "s3:ListBucketMultipartUploads",
      "s3:PutObject",
    ]
    resources = [
      var.lake_bucket_arn,
      "${var.lake_bucket_arn}/*",
    ]
  }

  statement {
    sid       = "WriteDeliveryLogs"
    effect    = "Allow"
    actions   = ["logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.firehose.arn}:*"]
  }
}

resource "aws_iam_role_policy" "firehose" {
  name   = "${local.name_prefix}-bronze-firehose"
  role   = aws_iam_role.firehose.id
  policy = data.aws_iam_policy_document.firehose.json
}

resource "aws_kinesis_firehose_delivery_stream" "bronze" {
  name        = "${local.name_prefix}-bronze"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.events.arn
    role_arn           = aws_iam_role.firehose.arn
  }

  extended_s3_configuration {
    role_arn   = aws_iam_role.firehose.arn
    bucket_arn = var.lake_bucket_arn

    buffering_interval = var.firehose_buffer_interval
    buffering_size     = var.firehose_buffer_size_mb
    compression_format = "UNCOMPRESSED"

    # !{timestamp:...} 프리픽스를 KST(Asia/Seoul, UTC+9, DST 없음)로 평가한다.
    # ⚠️ EventEnvelope의 ingested_at은 여전히 UTC(...Z). S3 파티션과 ingested_at의
    # 타임존이 다르므로, TRE-29 reconciliation은 UTC 5분 윈도우 → KST hour 파티션을
    # +9 변환해서 prune해야 한다 (claude.md §3 / storage-layout §4 참고).
    custom_time_zone = "Asia/Seoul"

    # event_type은 Firehose inline jq 파싱으로 레코드 본문에서 추출 (partitionKeyFromQuery).
    # source=realtime는 이 경로(Firehose) 고정값. historical은 Simulator가 별도 prefix로 적재.
    # 정상: bronze/event_type=<type>/source=realtime/year=.../month=.../day=.../hour=.../ (KST)
    prefix = "bronze/event_type=!{partitionKeyFromQuery:event_type}/source=realtime/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/"
    # JSON 파싱 실패 / 파티션 키 추출 실패 / 전송 실패 — 동적 키 참조 불가, 시간 파티션만
    error_output_prefix = "bronze_invalid/source=realtime/!{firehose:error-output-type}/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/"

    dynamic_partitioning_configuration {
      enabled = true
    }

    processing_configuration {
      enabled = true

      # 레코드 본문 JSON에서 event_type 추출
      processors {
        type = "MetadataExtraction"

        parameters {
          parameter_name  = "JsonParsingEngine"
          parameter_value = "JQ-1.6"
        }

        parameters {
          parameter_name  = "MetadataExtractionQuery"
          parameter_value = "{event_type:.event_type}"
        }
      }

      # object 안에서 레코드 사이에 개행 삽입 → NDJSON (한 object에 여러 event)
      processors {
        type = "AppendDelimiterToRecord"

        parameters {
          parameter_name  = "Delimiter"
          parameter_value = "\\n"
        }
      }
    }

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose.name
      log_stream_name = aws_cloudwatch_log_stream.firehose_s3.name
    }
  }

  depends_on = [aws_iam_role_policy.firehose]
}
