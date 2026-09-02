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
