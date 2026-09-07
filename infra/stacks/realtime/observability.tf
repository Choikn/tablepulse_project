# ---------------------------------------------------------------------------
# TRE-32 follow-up: CloudWatch Alarms for the Realtime path (Kinesis ->
# Firehose -> S3 Bronze, and Kinesis -> Managed Flink -> DynamoDB/Settlement).
#
# infra/modules/observability/main.tf's header explicitly deferred these two
# ("Realtime 경로(Kinesis/Firehose/Managed Flink)의 alarm은... realtime
# stack으로 미룬다") until this stack's own resources existed with something
# to alarm on. Both now do -- module.streaming and module.realtime already
# expose firehose_delivery_stream_name / flink_application_name -- so this
# closes that gap. No change to modules/streaming or modules/realtime
# themselves (see below for why these alarms don't actually reference those
# outputs despite them being available).
#
# Kept as plain resources here rather than reusing modules/observability:
# that module's variables all have no defaults, so a second invocation would
# mean either duplicating the module or making every existing variable
# optional -- which means adding `count` to already-deployed alarm resources
# (a Terraform state move) for no benefit, since these alarms have no reason
# to ever share a module instance with the batch pipeline's alarms.
#
# Dimensions deliberately do NOT reference module.streaming/module.realtime
# outputs (e.g. module.streaming.firehose_delivery_stream_name). This stack
# currently has unrelated pre-existing drift on both of those resources
# (Flink's code_content.file_key, Firehose's AppendDelimiterToRecord
# processor) that a plain `terraform apply` would also apply. `-target`
# does not isolate this: Terraform pulls in every resource a target
# depends on, and a reference to another resource's output attribute
# creates exactly that dependency edge. Deriving the same names locally
# instead -- both modules build them as "${local.name_prefix}-bronze" /
# "${local.name_prefix}-realtime" with local.name_prefix = var.project_name
# (no environment suffix, confirmed in modules/streaming/main.tf and
# modules/realtime/main.tf) -- keeps these alarms completely outside that
# dependency graph, so `-target`-ing just the 3 alarm resources here is
# guaranteed to touch nothing else. Once the drift above is resolved
# (owner: 김성철), switching back to the module output references is a
# one-line, zero-risk change.
#
# Metric choice:
#   - Firehose: DeliveryToS3.Success (AWS/Firehose) is the metric AWS itself
#     documents for detecting delivery failures -- it's the fraction (0-1) of
#     records successfully delivered to S3 per period; Average < 1 means at
#     least one record in that period failed delivery.
#   - Flink (Managed Service for Apache Flink / Kinesis Data Analytics v2):
#     fullRestarts counts full-job restarts (only happens on failure --
#     matches "restart"); numberOfFailedCheckpoints counts checkpoint
#     failures directly. Both are AWS/KinesisAnalytics application-level
#     metrics, which the Flink app's monitoring_configuration already emits
#     (metrics_level = "APPLICATION" in modules/realtime/main.tf).
#
# alarm_actions/ok_actions/insufficient_data_actions intentionally empty,
# matching modules/observability: console-only for now. An SNS topic ARN can
# be added later without recreating these resources.
# ---------------------------------------------------------------------------

locals {
  realtime_name_prefix = "${var.project_name}-${var.environment}"
}

resource "aws_cloudwatch_metric_alarm" "firehose_delivery_error" {
  alarm_name          = "${local.realtime_name_prefix}-firehose-delivery-error"
  alarm_description   = "TRE-32: Bronze Firehose delivery stream이 S3로 레코드를 전달하는 데 실패함 (DeliveryToS3.Success 평균이 1 미만)"
  namespace           = "AWS/Firehose"
  metric_name         = "DeliveryToS3.Success"
  dimensions          = { DeliveryStreamName = "${var.project_name}-bronze" }
  statistic           = "Average"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "flink_full_restarts" {
  alarm_name          = "${local.realtime_name_prefix}-flink-full-restarts"
  alarm_description   = "TRE-32: Managed Flink realtime 애플리케이션이 1회 이상 전체 재시작됨 (장애로 인한 job 재시작 가능성이 높음)"
  namespace           = "AWS/KinesisAnalytics"
  metric_name         = "fullRestarts"
  dimensions          = { Application = "${var.project_name}-realtime" }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "flink_checkpoint_failures" {
  alarm_name          = "${local.realtime_name_prefix}-flink-checkpoint-failures"
  alarm_description   = "TRE-32: Managed Flink realtime 애플리케이션의 checkpoint가 1회 이상 실패함"
  namespace           = "AWS/KinesisAnalytics"
  metric_name         = "numberOfFailedCheckpoints"
  dimensions          = { Application = "${var.project_name}-realtime" }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}
