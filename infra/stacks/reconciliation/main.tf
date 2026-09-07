data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

# TRE-25 realtime 스택: settlement Kinesis + realtime DynamoDB(RECON 행) + lake 버킷
data "terraform_remote_state" "realtime" {
  backend = "s3"

  config = {
    bucket = var.state_bucket_name
    key    = "${var.project_name}/${var.environment}/realtime/terraform.tfstate"
    region = var.aws_region
  }
}

# TRE-44 application-batch 스택: Glue Catalog DB + Athena WorkGroup + query 결과 위치
data "terraform_remote_state" "application_batch" {
  backend = "s3"

  config = {
    bucket = var.state_bucket_name
    key    = "${var.project_name}/${var.environment}/application-batch/terraform.tfstate"
    region = var.aws_region
  }
}

locals {
  realtime_table_name = data.terraform_remote_state.realtime.outputs.realtime_table_name
  # realtime 스택 재apply 없이도 plan이 되도록 이름에서 ARN을 구성한다.
  realtime_table_arn = "arn:${data.aws_partition.current.partition}:dynamodb:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${local.realtime_table_name}"
}

module "reconciliation" {
  source = "../../modules/reconciliation"

  project_name = var.project_name
  environment  = var.environment
  aws_region   = var.aws_region

  lake_bucket_name = data.terraform_remote_state.realtime.outputs.lake_bucket_name
  lake_bucket_arn  = data.terraform_remote_state.realtime.outputs.lake_bucket_arn

  glue_database_name       = data.terraform_remote_state.application_batch.outputs.glue_database_name
  athena_workgroup_name    = data.terraform_remote_state.application_batch.outputs.athena_workgroup_name
  athena_query_results_uri = data.terraform_remote_state.application_batch.outputs.athena_query_results_uri

  realtime_table_name = local.realtime_table_name
  realtime_table_arn  = local.realtime_table_arn

  settlement_stream_name = data.terraform_remote_state.realtime.outputs.settlement_stream_name
  settlement_stream_arn  = data.terraform_remote_state.realtime.outputs.settlement_stream_arn

  
}
