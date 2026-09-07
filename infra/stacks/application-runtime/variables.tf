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
  default     = "tablepulse-tfstate-827913617635"
}

variable "environment" {
  description = "배포 환경"
  type        = string
  default     = "dev"
}

variable "demo_operations_enabled" {
  description = "Enable guarded synthetic replenishment operations in non-production"
  type        = bool
  default     = false
}

variable "backend_image_tag" {
  description = "Backend와 Outbox Worker task definition에 사용할 immutable ECR tag"
  type        = string
  default     = "bootstrap"
}

variable "generator_image_tag" {
  description = "Realtime Producer task definition에 사용할 immutable Generator ECR tag"
  type        = string
  default     = "bootstrap"
}

variable "backend_desired_count" {
  description = "RDS migration/master/snapshot bootstrap 완료 전에는 0 유지"
  type        = number
  default     = 0
}

variable "outbox_worker_desired_count" {
  description = "RDS migration/master/snapshot bootstrap 완료 전에는 0 유지"
  type        = number
  default     = 0
}

variable "realtime_producer_desired_count" {
  description = "Backend API bootstrap과 image publish 완료 전에는 0 유지"
  type        = number
  default     = 0
}
