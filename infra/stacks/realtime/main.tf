# TRE-24: 원본 이벤트 durable replay 경로
# Kinesis Data Streams → Firehose(inline jq 파티셔닝) → S3 Bronze
module "storage" {
  source = "../../modules/storage"

  project_name = var.project_name
}

module "streaming" {
  source = "../../modules/streaming"

  project_name    = var.project_name
  environment     = var.environment
  lake_bucket_arn = module.storage.lake_bucket_arn
}

# TRE-25: Kinesis → Managed Flink → DynamoDB realtime serving projection + settlement state
module "realtime" {
  source = "../../modules/realtime"

  project_name = var.project_name
  environment  = var.environment
  aws_region   = var.aws_region

  kinesis_events_stream_arn  = module.streaming.kinesis_stream_arn
  kinesis_events_stream_name = module.streaming.kinesis_stream_name

  lake_bucket_arn  = module.storage.lake_bucket_arn
  lake_bucket_name = module.storage.lake_bucket_name

  app_bundle_s3_key               = var.flink_app_bundle_s3_key
  flink_application_restore_type  = var.flink_application_restore_type
  flink_application_snapshot_name = var.flink_application_snapshot_name
  flink_allow_non_restored_state  = var.flink_allow_non_restored_state
}
