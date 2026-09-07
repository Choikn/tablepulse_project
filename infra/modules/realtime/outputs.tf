output "settlement_stream_name" {
  description = "Settlement 컨트롤 신호 Kinesis 스트림 이름"
  value       = aws_kinesis_stream.settlement.name
}

output "settlement_stream_arn" {
  value = aws_kinesis_stream.settlement.arn
}

output "realtime_table_name" {
  description = "Realtime Current Read Model 단일 DynamoDB 테이블"
  value       = aws_dynamodb_table.realtime.name
}

output "realtime_table_arn" {
  value = aws_dynamodb_table.realtime.arn
}

output "flink_application_name" {
  value = aws_kinesisanalyticsv2_application.realtime.name
}

output "flink_application_arn" {
  value = aws_kinesisanalyticsv2_application.realtime.arn
}

output "flink_service_role_arn" {
  value = aws_iam_role.flink.arn
}

output "flink_events_efo_consumer_name" {
  description = "Flink events source가 attach하는 EFO 컨슈머 이름 (registration=NONE)"
  value       = aws_kinesis_stream_consumer.flink_events.name
}

output "flink_events_efo_consumer_arn" {
  value = aws_kinesis_stream_consumer.flink_events.arn
}
