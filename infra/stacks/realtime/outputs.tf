output "kinesis_stream_name" {
  description = "Bronze 수집용 Kinesis Data Stream 이름"
  value       = module.streaming.kinesis_stream_name
}

output "kinesis_stream_arn" {
  description = "Bronze 수집용 Kinesis Data Stream ARN"
  value       = module.streaming.kinesis_stream_arn
}

output "lake_bucket_name" {
  description = "Data Lake S3 버킷 (Bronze는 bronze/ prefix)"
  value       = module.storage.lake_bucket_name
}

output "lake_bucket_arn" {
  description = "Data Lake S3 버킷 ARN"
  value       = module.storage.lake_bucket_arn
}

output "bronze_prefix" {
  description = "정상 이벤트가 적재되는 prefix"
  value       = module.streaming.bronze_prefix
}

output "firehose_delivery_stream_name" {
  description = "Bronze로 적재하는 Firehose delivery stream"
  value       = module.streaming.firehose_delivery_stream_name
}

output "settlement_stream_name" {
  description = "Settlement 컨트롤 신호 Kinesis 스트림"
  value       = module.realtime.settlement_stream_name
}

output "settlement_stream_arn" {
  value = module.realtime.settlement_stream_arn
}

output "realtime_table_name" {
  description = "Realtime Current Read Model 단일 DynamoDB 테이블 (single-table)"
  value       = module.realtime.realtime_table_name
}

output "realtime_table_arn" {
  description = "Realtime Current Read Model 단일 DynamoDB 테이블 ARN"
  value       = module.realtime.realtime_table_arn
}

output "flink_application_name" {
  description = "Managed Service for Apache Flink 애플리케이션"
  value       = module.realtime.flink_application_name
}
