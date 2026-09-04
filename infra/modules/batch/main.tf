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
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = [var.silver_etl_lambda_arn]
      }
    ]
  })
}

resource "aws_sfn_state_machine" "silver_batch" {
  name     = "${var.project_name}-${var.environment}-silver-batch"
  type     = "EXPRESS"
  role_arn = aws_iam_role.state_machine.arn

  definition = jsonencode({
    Comment = "TRE-26 Bronze -> Silver canonical batch"
    StartAt = "SilverETL"
    States = {
      SilverETL = {
        Type     = "Task"
        Resource = var.silver_etl_lambda_arn
        Parameters = {
          "target_date.$"  = "$.target_date"
          "execution_id.$" = "$$.Execution.Id"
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
