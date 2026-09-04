variable "project_name" {
  description = "프로젝트 이름"
  type        = string
  default     = "tablepulse"
}

variable "aws_region" {
  description = "AWS 리전"
  type        = string
  default     = "ca-central-1"
}

variable "state_bucket_name" {
  description = "Terraform 상태 파일을 저장할 S3 버킷 이름"
  type        = string
  default     = "tablepulse-tfstate-827913617635" # AWS 계정 ID로 고유성 확보
}

variable "environment" {
  description = "배포 환경"
  type        = string
  default     = "dev"
}

variable "flink_app_bundle_s3_key" {
  description = <<-EOT
    Managed Flink 애플리케이션 zip 번들의 S3 key
    (`s3://<lake>/system/flink/artifacts/...`). 기본값은 CI plan 통과용 placeholder.
    실제 배포: `flink/scripts/build_bundle.sh` → S3 업로드 → 이 값 갱신 → apply.
  EOT
  type        = string
  default     = "system/flink/artifacts/app.zip"
}
