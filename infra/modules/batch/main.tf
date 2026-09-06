resource "aws_iam_role" "state_machine" {
  name = "${var.project_name}-${var.environment}-silver-batch-sfn"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = "states.amazonaws.com" }
        Action    = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "invoke_lambda" {
  name = "invoke-silver-batch-lambdas"
  role = aws_iam_role.state_machine.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["lambda:InvokeFunction"]
        Resource = [
          var.silver_etl_lambda_arn,
          var.periodic_gold_lambda_arn,
        ]
      }
    ]
  })
}

resource "aws_sfn_state_machine" "silver_batch" {
  name = "${var.project_name}-${var.environment}-silver-batch"
  # Periodic Gold synchronously executes Athena CTAS and validation queries.
  # Its 15-minute Lambda boundary does not fit the five-minute EXPRESS limit.
  type     = "STANDARD"
  role_arn = aws_iam_role.state_machine.arn

  definition = jsonencode({
    Comment = "TRE-26 Bronze -> Silver canonical batch"
    StartAt = "SilverETL"
    States = {
      SilverETL = {
        Type     = "Task"
        Resource = var.silver_etl_lambda_arn
        Parameters = {
          "input.$"        = "$"
          "execution_id.$" = "$$.Execution.Id"
        }
        Next = "PeriodicGold"
      }
      PeriodicGold = {
        Type     = "Task"
        Resource = var.periodic_gold_lambda_arn
        Parameters = {
          "target_date.$"     = "$.target_date"
          history_window_days = 84
          # TRE-32: without this, the Gold half of a daily execution has no
          # field in common with its preceding SilverETL row in
          # ops_processing_run (Gold generates its own processing_run_id
          # independent of the execution). Passing execution_id lets both
          # rows be joined back to the same Step Functions execution.
          "execution_id.$" = "$$.Execution.Id"
        }
        End = true
      }
    }
  })
}

# Historical rebuild can run longer than the five-minute EXPRESS workflow
# limit. It is deliberately separate from the scheduled Realtime/date batch:
# the Standard workflow has no scheduler and is started only for a validated
# Historical subset replacement.
resource "aws_sfn_state_machine" "historical_silver_rebuild" {
  name     = "${var.project_name}-${var.environment}-historical-silver-rebuild"
  type     = "STANDARD"
  role_arn = aws_iam_role.state_machine.arn

  definition = jsonencode({
    Comment = "Historical Silver subset rebuild: candidate -> validate -> per-Fact atomic publish -> GoldReady"
    StartAt = "Prepare"
    States = {
      Prepare = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "prepare", "request.$" = "$" }
        Next       = "BuildCandidate"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      BuildCandidate = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "build_candidate", "request.$" = "$.request" }
        Next       = "ValidateCandidate"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      ValidateCandidate = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "validate_candidate", "request.$" = "$.request" }
        Next       = "CaptureSnapshotIds"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      CaptureSnapshotIds = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "capture_snapshots", "request.$" = "$.request" }
        Next       = "PublishFactOrder"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      PublishFactOrder = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "publish_fact_order", "request.$" = "$.request" }
        Next       = "PublishFactOrderItem"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      PublishFactOrderItem = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "publish_fact_order_item", "request.$" = "$.request" }
        Next       = "PublishFactInventoryMovement"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      PublishFactInventoryMovement = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "publish_fact_inventory_movement", "request.$" = "$.request" }
        Next       = "PublishFactPurchaseOrder"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      PublishFactPurchaseOrder = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "publish_fact_purchase_order", "request.$" = "$.request" }
        Next       = "PublishFactReceipt"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      PublishFactReceipt = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "publish_fact_receipt", "request.$" = "$.request" }
        Next       = "VerifyPublish"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      VerifyPublish = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "verify_publish", "request.$" = "$.request" }
        Next       = "GoldReady"
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "RollbackPublishedFacts" }]
      }
      GoldReady = { Type = "Succeed" }
      RollbackPublishedFacts = {
        Type       = "Task"
        Resource   = var.silver_etl_lambda_arn
        Parameters = { operation = "rollback_published", "request.$" = "$.request" }
        Next       = "MarkFailed"
      }
      MarkFailed = {
        Type     = "Task"
        Resource = var.silver_etl_lambda_arn
        Parameters = {
          operation   = "mark_failed"
          "request.$" = "$.request"
          error       = "Historical Silver rebuild workflow failed; see manifest for the phase-level cause."
        }
        End = true
      }
    }
  })
}

# ---------------------------------------------------------------------------
# EventBridge Scheduler: 하루 1회(또는 그 이상) 자동으로 SilverETL Step
# Functions를 실행한다. schedule_expression 값(주기/시각)은 팀이 아직
# 확정하지 않아서 default 없이 필수 변수로만 남겨뒀다.
# ---------------------------------------------------------------------------
resource "aws_iam_role" "scheduler" {
  name = "${var.project_name}-${var.environment}-silver-batch-scheduler"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = "scheduler.amazonaws.com" }
        Action    = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "scheduler_start_execution" {
  name = "start-silver-batch-execution"
  role = aws_iam_role.scheduler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["states:StartExecution"]
        Resource = [aws_sfn_state_machine.silver_batch.arn]
      }
    ]
  })
}

resource "aws_scheduler_schedule" "silver_batch" {
  name                         = "${var.project_name}-${var.environment}-silver-batch"
  schedule_expression          = var.silver_batch_schedule_expression
  schedule_expression_timezone = var.silver_batch_schedule_timezone

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sfn_state_machine.silver_batch.arn
    role_arn = aws_iam_role.scheduler.arn

    # target_date를 명시적으로 null로 넘긴다. 키 자체가 없으면 ASL의
    # "target_date.$": "$.target_date" JSONPath 참조가 런타임에 "경로를
    # 찾을 수 없음" 에러를 낸다 - null이면 키는 있고 값만 없는 상태라
    # 정상적으로 넘어가고, Lambda의 _default_target_date()가 대신 채운다.
    input = jsonencode({
      target_date = null
    })
  }
}
