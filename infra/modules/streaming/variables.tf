variable "project_name" {
  description = "프로젝트 이름 (리소스 이름 접두어)"
  type        = string
  default     = "tablepulse"
}

variable "environment" {
  description = "배포 환경"
  type        = string
  default     = "dev"
}

variable "lake_bucket_arn" {
  description = "Bronze를 적재할 Data Lake S3 버킷 ARN (storage 모듈 output)"
  type        = string
}

variable "kinesis_shard_count" {
  description = "Kinesis Data Streams 샤드 수 (PROVISIONED 모드)"
  type        = number
  default     = 1
}

variable "kinesis_retention_hours" {
  description = "Kinesis 레코드 보존 시간(시간 단위, 최소 24)"
  type        = number
  default     = 24
}

variable "firehose_buffer_interval" {
  description = "Firehose S3 flush 버퍼 간격(초)."
  type        = number
  default     = 60
}

variable "firehose_buffer_size_mb" {
  description = "Firehose S3 flush 버퍼 크기(MB). 간격보다 먼저 도달하면 flush. dynamic partitioning 사용 시 최소 64"
  type        = number
  default     = 64

  validation {
    condition     = var.firehose_buffer_size_mb >= 64
    error_message = "dynamic partitioning 사용 중이라 buffer size는 최소 64(MB)여야 합니다."
  }
}

variable "log_retention_days" {
  description = "CloudWatch 로그 그룹 보존 기간(일)"
  type        = number
  default     = 14
}
