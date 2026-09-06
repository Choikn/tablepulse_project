output "lake_bucket_name" {
  description = "Realtime stack에서 재사용하는 공용 Data Lake S3 버킷 이름"
  value       = local.lake_bucket_name
}

output "lake_bucket_arn" {
  description = "Realtime stack에서 재사용하는 공용 Data Lake S3 버킷 ARN"
  value       = local.lake_bucket_arn
}

output "glue_database_name" {
  description = "Batch용 Glue Catalog Database 이름"
  value       = aws_glue_catalog_database.lake.name
}

output "bronze_historical_table_name" {
  description = "run_id-scoped Historical Bronze Athena table"
  value       = aws_glue_catalog_table.bronze_historical.name
}

output "athena_workgroup_name" {
  description = "Historical smoke 및 periodic batch용 Athena WorkGroup 이름"
  value       = aws_athena_workgroup.batch.name
}

output "athena_query_results_uri" {
  description = "동일 lake bucket 내 Athena query result 위치"
  value       = local.athena_query_results_uri
}

output "batch_lake_execution_policy_arn" {
  description = "Batch 실행 주체에 연결할 최소 lake/Glue/Athena IAM policy ARN"
  value       = aws_iam_policy.batch_lake_execution.arn
}

# ---------------------------------------------------------------------------
# TRE-26: Silver idempotent batch pipeline
# ---------------------------------------------------------------------------
output "silver_lambda_execution_role_arn" {
  description = "TRE-26 Silver ETL Lambda 실행 role ARN"
  value       = module.compute.lambda_execution_role_arn
}

output "silver_etl_lambda_arn" {
  description = "TRE-26 Silver ETL Lambda ARN"
  value       = module.compute.silver_etl_function_arn
}

output "silver_etl_ecr_repository_url" {
  description = "TRE-26 Silver ETL 컨테이너 이미지를 push할 ECR repository URL"
  value       = module.compute.silver_etl_ecr_repository_url
}

output "periodic_gold_lambda_arn" {
  value = module.compute.periodic_gold_function_arn
}

output "periodic_gold_ecr_repository_url" {
  value = module.compute.periodic_gold_ecr_repository_url
}

output "silver_batch_state_machine_arn" {
  description = "TRE-26 Bronze -> Silver canonical batch Step Functions(Express) ARN"
  value       = module.batch.state_machine_arn
}

output "historical_silver_rebuild_state_machine_arn" {
  description = "Historical subset replacement용 Standard Step Functions ARN"
  value       = module.batch.historical_rebuild_state_machine_arn
}

output "silver_batch_schedule_arn" {
  description = "TRE-26 Silver 배치 자동 실행용 EventBridge Scheduler ARN"
  value       = module.batch.schedule_arn
}

# ---------------------------------------------------------------------------
# TRE-32: Observability / Processing Traceability
# ---------------------------------------------------------------------------
output "ops_processing_run_table_name" {
  description = "TRE-32 append-only Processing Traceability 로그 Athena table"
  value       = aws_glue_catalog_table.ops_processing_run.name
}

output "silver_etl_errors_alarm_arn" {
  description = "TRE-32 Silver ETL Lambda Errors CloudWatch Alarm ARN"
  value       = module.observability.silver_etl_errors_alarm_arn
}

output "silver_batch_execution_failed_alarm_arn" {
  description = "TRE-32 daily Silver batch(EXPRESS) 실행 실패 CloudWatch Alarm ARN"
  value       = module.observability.silver_batch_execution_failed_alarm_arn
}

output "historical_silver_rebuild_execution_failed_alarm_arn" {
  description = "TRE-32 Historical subset rebuild(STANDARD) 실행 실패 CloudWatch Alarm ARN"
  value       = module.observability.historical_silver_rebuild_execution_failed_alarm_arn
}
