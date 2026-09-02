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
