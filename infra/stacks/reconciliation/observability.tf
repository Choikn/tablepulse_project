# ---------------------------------------------------------------------------
# TRE-32 follow-up: CloudWatch Alarms for the 5-min Reconciliation / Targeted
# Settlement path (TRE-29): detect / compute_correction / reverify Lambdas +
# the Targeted Settlement Step Functions state machine.
#
# infra/modules/observability/main.tf's header explicitly deferred this
# ("TRE-29 구현 이후로 미룬다 - writer가 없는 대상에 대한 alarm은 만들 수
# 없다") until this reconciliation stack's own Lambda/state machine
# resources existed to alarm on. They now do -- module.reconciliation
# exposes detect_function_name / compute_correction_function_name /
# reverify_function_name / state_machine_arn -- so this closes that gap.
#
# Kept as plain resources here rather than a second modules/observability
# invocation, matching the precedent already set in
# infra/stacks/realtime/observability.tf: that module's variables all have
# no defaults, so reusing it a second time for an unrelated set of alarms
# would mean either duplicating the module or making every existing
# variable optional. Unlike the realtime stack, there's no known drift on
# module.reconciliation's resources, so these alarms reference its outputs
# directly instead of deriving names locally.
#
# alarm_actions/ok_actions/insufficient_data_actions intentionally empty,
# matching modules/observability and the realtime stack: console-only for
# now. An SNS topic ARN can be added later without recreating these
# resources.
# ---------------------------------------------------------------------------

locals {
  recon_name_prefix = "${var.project_name}-${var.environment}"
}

resource "aws_cloudwatch_metric_alarm" "recon_detect_errors" {
  alarm_name          = "${local.recon_name_prefix}-recon-detect-errors"
  alarm_description   = "TRE-32: 5분 Reconciliation detect Lambda가 1회 이상 에러로 종료됨"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = module.reconciliation.detect_function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "recon_compute_correction_errors" {
  alarm_name          = "${local.recon_name_prefix}-recon-compute-correction-errors"
  alarm_description   = "TRE-32: Targeted Settlement compute_correction Lambda가 1회 이상 에러로 종료됨"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = module.reconciliation.compute_correction_function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "recon_reverify_errors" {
  alarm_name          = "${local.recon_name_prefix}-recon-reverify-errors"
  alarm_description   = "TRE-32: Targeted Settlement reverify Lambda가 1회 이상 에러로 종료됨"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = module.reconciliation.reverify_function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "targeted_settlement_execution_failed" {
  alarm_name          = "${local.recon_name_prefix}-targeted-settlement-execution-failed"
  alarm_description   = "TRE-32: Targeted Settlement Step Functions 실행이 실패함"
  namespace           = "AWS/States"
  metric_name         = "ExecutionsFailed"
  dimensions          = { StateMachineArn = module.reconciliation.state_machine_arn }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}
