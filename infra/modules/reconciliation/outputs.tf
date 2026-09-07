output "bronze_events_table_name" {
  description = "Bronze count/targeted 쿼리가 사용하는 Athena external table"
  value       = aws_glue_catalog_table.bronze_events.name
}

output "detect_function_name" {
  description = "5분 reconciliation detect Lambda 이름"
  value       = aws_lambda_function.detect.function_name
}

output "detect_function_arn" {
  value = aws_lambda_function.detect.arn
}

output "compute_correction_function_name" {
  value = aws_lambda_function.compute_correction.function_name
}

output "reverify_function_name" {
  value = aws_lambda_function.reverify.function_name
}

output "state_machine_arn" {
  description = "Targeted Settlement Step Functions state machine ARN"
  value       = aws_sfn_state_machine.targeted_settlement.arn
}

output "schedule_name" {
  description = "detect Lambda를 5분마다 트리거하는 EventBridge Scheduler"
  value       = aws_scheduler_schedule.recon_5m.name
}

output "lambda_role_arn" {
  value = aws_iam_role.lambda.arn
}
