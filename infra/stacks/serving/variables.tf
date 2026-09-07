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

variable "environment" {
  description = "배포 환경"
  type        = string
  default     = "dev"
}

variable "state_bucket_name" {
  description = "Terraform 상태 파일 S3 버킷"
  type        = string
  default     = "tablepulse-tfstate-827913617635"
}

variable "store_id" {
  description = "서빙 대상 매장 (매장 1개)"
  type        = string
  default     = "STORE-001"
}

variable "enable_analytics" {
  description = "Bedrock ask 경로에서 Athena analytics 템플릿 사용 여부 (Glue/WG 있을 때만)"
  type        = bool
  default     = false
}

variable "ops_api_key" {
  description = "설정 시 /api/ops/traceability 가 x-api-key 헤더를 요구함 (빈값=인증 없음)"
  type        = string
  default     = ""
  sensitive   = true
}

variable "decision_api_base_url" {
  description = "Internal backend Decision API base URL"
  type        = string
  default     = ""
}
