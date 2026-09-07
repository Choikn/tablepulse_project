output "site_bucket_name" {
  description = "React 빌드 산출물 업로드 대상 S3 버킷"
  value       = module.serving.site_bucket_name
}

output "cloudfront_domain_name" {
  description = "점주 UI 도메인 (https://<이것>). /api/* 는 API Gateway로 라우팅"
  value       = module.serving.cloudfront_domain_name
}

output "cloudfront_distribution_id" {
  description = "배포 후 캐시 무효화용"
  value       = module.serving.cloudfront_distribution_id
}

output "api_endpoint" {
  description = "API Gateway 직접 엔드포인트 (디버그용)"
  value       = module.serving.api_endpoint
}

output "reference_upload_hint" {
  value = module.serving.reference_upload_hint
}
