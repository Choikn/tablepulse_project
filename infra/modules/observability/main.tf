# ---------------------------------------------------------------------------
# TRE-32: Observability — CloudWatch Alarm for the existing Silver Batch
# pipeline (Silver ETL Lambda + the two Step Functions state machines).
#
# 1차 범위는 지금 실제로 존재하는 파이프라인으로 한정한다. Realtime
# 경로(Kinesis/Firehose/Managed Flink)의 alarm은 infra/stacks/realtime/
# observability.tf에서, TRE-29(Reconciliation/Settlement)에 대한 alarm은
# infra/stacks/reconciliation/observability.tf에서 각각 다룬다 - 두 경로 모두
# 이 모듈의 변수에 default가 없어 재사용 대신 plain resource로 뒀다(각 파일
# 상단 코멘트 참고).
#
# alarm_actions/ok_actions/insufficient_data_actions을 의도적으로 비워둔다:
# 지금은 CloudWatch 콘솔에서 Alarm 상태(OK/ALARM)만 확인하면 되는 단계로
# 팀이 결정했다. 여기에 SNS Topic ARN을 나중에 추가하기만 하면 알림
#채널을 붙일 수 있고, 이 리소스 자체를 다시 만들 필요는 없다 - Alarm
# 상태를 나중에 대시보드(CloudWatch Dashboard 위젯이든 커스텀 대시보드가
# DescribeAlarms로 읽어오든)에 노출하는 것도 이 리소스를 그대로 참조하면
# 되고 별도 준비가 필요 없다.
# ---------------------------------------------------------------------------

locals {
  name_prefix = "${var.project_name}-${var.environment}"
}

resource "aws_cloudwatch_metric_alarm" "silver_etl_errors" {
  alarm_name          = "${local.name_prefix}-silver-etl-errors"
  alarm_description   = "TRE-32: Silver ETL Lambda가 1회 이상 에러로 종료됨 (daily batch 또는 historical rebuild phase 어느 쪽 호출이든)"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = var.silver_etl_lambda_function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "silver_batch_execution_failed" {
  alarm_name          = "${local.name_prefix}-silver-batch-execution-failed"
  alarm_description   = "TRE-32: 하루 2회 자동 실행되는 daily Silver batch(EXPRESS) 실행이 실패함"
  namespace           = "AWS/States"
  metric_name         = "ExecutionsFailed"
  dimensions          = { StateMachineArn = var.silver_batch_state_machine_arn }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "historical_silver_rebuild_execution_failed" {
  alarm_name          = "${local.name_prefix}-historical-silver-rebuild-execution-failed"
  alarm_description   = "TRE-32: Historical subset rebuild(STANDARD) 실행이 실패함 - manifest 기준 RollbackPublishedFacts/MarkFailed로 빠진 상태일 가능성이 높음"
  namespace           = "AWS/States"
  metric_name         = "ExecutionsFailed"
  dimensions          = { StateMachineArn = var.historical_rebuild_state_machine_arn }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "periodic_gold_errors" {
  alarm_name          = "${local.name_prefix}-periodic-gold-errors"
  alarm_description   = "TRE-32: Periodic Gold Lambda가 1회 이상 에러로 종료됨 - 지금까지는 이 Lambda를 호출하는 State Machine 실행 실패(silver_batch_execution_failed)로만 간접적으로 감지됐음"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = var.periodic_gold_lambda_function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}
