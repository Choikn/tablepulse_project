output "state_machine_arn" {
  value = aws_sfn_state_machine.silver_batch.arn
}

output "state_machine_name" {
  value = aws_sfn_state_machine.silver_batch.name
}

output "historical_rebuild_state_machine_arn" {
  description = "Historical subset replacement용 Standard Step Functions ARN"
  value       = aws_sfn_state_machine.historical_silver_rebuild.arn
}

output "historical_rebuild_state_machine_name" {
  description = "Historical subset replacement용 Standard Step Functions 이름"
  value       = aws_sfn_state_machine.historical_silver_rebuild.name
}

output "schedule_arn" {
  description = "TRE-26 Silver 배치 자동 실행용 EventBridge Scheduler ARN"
  value       = aws_scheduler_schedule.silver_batch.arn
}

output "schedule_name" {
  description = "TRE-26 Silver 배치 자동 실행용 EventBridge Scheduler 이름"
  value       = aws_scheduler_schedule.silver_batch.name
}
