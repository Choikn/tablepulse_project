output "bronze_events_table_name" {
  description = "Bronze count/targeted 쿼리용 Athena external table"
  value       = module.reconciliation.bronze_events_table_name
}

output "detect_function_name" {
  description = "5분 reconciliation detect Lambda"
  value       = module.reconciliation.detect_function_name
}

output "state_machine_arn" {
  description = "Targeted Settlement Step Functions state machine ARN"
  value       = module.reconciliation.state_machine_arn
}

output "schedule_name" {
  description = "detect Lambda 5분 트리거 EventBridge Scheduler"
  value       = module.reconciliation.schedule_name
}
