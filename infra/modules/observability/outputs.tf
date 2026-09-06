output "silver_etl_errors_alarm_arn" {
  value = aws_cloudwatch_metric_alarm.silver_etl_errors.arn
}

output "silver_batch_execution_failed_alarm_arn" {
  value = aws_cloudwatch_metric_alarm.silver_batch_execution_failed.arn
}

output "historical_silver_rebuild_execution_failed_alarm_arn" {
  value = aws_cloudwatch_metric_alarm.historical_silver_rebuild_execution_failed.arn
}
