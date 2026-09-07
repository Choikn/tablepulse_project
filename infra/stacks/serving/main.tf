data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

# TRE-25 realtime 스택: realtime DynamoDB 테이블 + lake 버킷
data "terraform_remote_state" "realtime" {
  backend = "s3"

  config = {
    bucket = var.state_bucket_name
    key    = "${var.project_name}/${var.environment}/realtime/terraform.tfstate"
    region = var.aws_region
  }
}

# application-batch 스택 (분석 경로용 Glue/Athena). enable_analytics일 때만 참조.
data "terraform_remote_state" "application_batch" {
  count   = var.enable_analytics ? 1 : 0
  backend = "s3"

  config = {
    bucket = var.state_bucket_name
    key    = "${var.project_name}/${var.environment}/application-batch/terraform.tfstate"
    region = var.aws_region
  }
}

locals {
  realtime_table_name = data.terraform_remote_state.realtime.outputs.realtime_table_name
  # realtime 재apply 없이도 plan되도록 이름에서 ARN 구성
  realtime_table_arn = "arn:${data.aws_partition.current.partition}:dynamodb:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${local.realtime_table_name}"

  athena_workgroup_name    = var.enable_analytics ? data.terraform_remote_state.application_batch[0].outputs.athena_workgroup_name : ""
  athena_query_results_uri = var.enable_analytics ? data.terraform_remote_state.application_batch[0].outputs.athena_query_results_uri : ""
  glue_database_name       = var.enable_analytics ? data.terraform_remote_state.application_batch[0].outputs.glue_database_name : ""
  athena_workgroup_arn     = var.enable_analytics ? "arn:${data.aws_partition.current.partition}:athena:${var.aws_region}:${data.aws_caller_identity.current.account_id}:workgroup/${local.athena_workgroup_name}" : ""
}

module "serving" {
  source = "../../modules/serving"

  project_name = var.project_name
  environment  = var.environment
  aws_region   = var.aws_region
  store_id     = var.store_id

  realtime_table_name = local.realtime_table_name
  realtime_table_arn  = local.realtime_table_arn

  lake_bucket_name = data.terraform_remote_state.realtime.outputs.lake_bucket_name
  lake_bucket_arn  = data.terraform_remote_state.realtime.outputs.lake_bucket_arn

  events_stream_name     = data.terraform_remote_state.realtime.outputs.kinesis_stream_name
  flink_application_name = data.terraform_remote_state.realtime.outputs.flink_application_name
  ops_api_key            = var.ops_api_key

  glue_database_name       = local.glue_database_name
  athena_workgroup_name    = local.athena_workgroup_name
  athena_workgroup_arn     = local.athena_workgroup_arn
  athena_query_results_uri = local.athena_query_results_uri
}
