output "site_bucket_name" {
  description = "React 빌드 산출물을 업로드할 S3 버킷"
  value       = aws_s3_bucket.site.bucket
}

output "cloudfront_domain_name" {
  description = "점주 UI 접속 도메인 (https://<이것>)"
  value       = aws_cloudfront_distribution.cdn.domain_name
}

output "cloudfront_distribution_id" {
  description = "배포 후 캐시 무효화(invalidation)에 사용"
  value       = aws_cloudfront_distribution.cdn.id
}

output "api_endpoint" {
  description = "API Gateway 직접 엔드포인트 (CloudFront 통하면 /api/* 로 접근)"
  value       = aws_apigatewayv2_api.api.api_endpoint
}

output "dashboard_function_name" {
  value = aws_lambda_function.dashboard.function_name
}

output "ask_function_name" {
  value = aws_lambda_function.ask.function_name
}

output "ops_function_name" {
  value = aws_lambda_function.ops.function_name
}

output "reference_upload_hint" {
  description = "마스터데이터 JSON 업로드 위치"
  value       = "s3://${var.lake_bucket_name}/${var.reference_s3_key}"
}
