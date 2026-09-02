variable "project_name" {
  description = "프로젝트 이름 (리소스 이름 접두어)"
  type        = string
  default     = "tablepulse"
}

variable "lake_bucket_name" {
  description = "Data Lake S3 버킷 이름. 빈 값이면 <project_name>-lake 로 계산"
  type        = string
  default     = ""
}

variable "lake_bucket_force_destroy" {
  description = "destroy 시 버킷 내용까지 삭제 허용 (dev 정리 편의)"
  type        = bool
  default     = true
}
