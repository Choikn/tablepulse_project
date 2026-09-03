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
