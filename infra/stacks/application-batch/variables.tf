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
