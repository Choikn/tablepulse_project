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

variable "aws_region" {
  description = "런타임이 Kinesis/DynamoDB에 접근할 리전 (Flink property group에 주입)"
  type        = string
}

variable "kinesis_events_stream_arn" {
  description = "실시간 이벤트 소스 Kinesis 스트림 ARN (streaming 모듈 output)"
  type        = string
}

variable "kinesis_events_stream_name" {
  description = "실시간 이벤트 소스 Kinesis 스트림 이름 (Flink Kinesis connector용)"
  type        = string
}

variable "lake_bucket_arn" {
  description = "Data Lake S3 버킷 ARN (Flink 코드 번들 / checkpoint 경로)"
  type        = string
}

variable "lake_bucket_name" {
  description = "Data Lake S3 버킷 이름"
  type        = string
}

variable "app_bundle_s3_key" {
  description = <<-EOT
    MSF 애플리케이션 zip 번들의 S3 key. `flink/scripts/build_bundle.sh` 산출물을
    `s3://<lake>/system/flink/artifacts/` 에 업로드한 뒤 그 key를 지정한다.
    기본값은 CI `plan`/`validate` 통과용 placeholder — 실제 배포 전 갱신 필요.
  EOT
  type        = string
  default     = "system/flink/artifacts/app.zip"
}

variable "flink_application_restore_type" {
  description = "Managed Flink restore strategy used during application updates"
  type        = string
  default     = "RESTORE_FROM_LATEST_SNAPSHOT"
}

variable "flink_application_snapshot_name" {
  description = "Optional Managed Flink snapshot name for custom restore"
  type        = string
  default     = null
}

variable "flink_allow_non_restored_state" {
  description = "Whether Flink may discard state during restore; TRE-48 keeps this false"
  type        = bool
  default     = false
}

variable "flink_runtime_environment" {
  description = "Managed Flink 런타임 버전"
  type        = string
  default     = "FLINK-1_20"
}

variable "kinesis_connector_jar" {
  description = "번들 lib/ 안의 Kinesis connector jar 파일명 (build_bundle.sh와 일치)"
  type        = string
  default     = "flink-sql-connector-kinesis-5.0.0-1.20.jar"
}

variable "settlement_shard_count" {
  description = "Settlement Kinesis 스트림 샤드 수 (PROVISIONED, 저빈도라 1로 충분)"
  type        = number
  default     = 1
}

variable "parallelism" {
  description = "Flink job 병렬도"
  type        = number
  default     = 1
}

variable "checkpoint_interval_ms" {
  description = "체크포인트 간격(ms)"
  type        = number
  default     = 60000
}

variable "store_timezone" {
  description = "매장 영업일 경계 계산에 쓰는 타임존"
  type        = string
  default     = "Asia/Seoul"
}

variable "sequence_gap_grace_ms" {
  description = "GAP_PENDING → CONFIRMED_GAP 판정 유예(ms)"
  type        = number
  default     = 120000
}

variable "recon_window_ttl_seconds" {
  description = "reconciliation window row DynamoDB TTL(초)"
  type        = number
  default     = 604800
}

variable "log_retention_days" {
  description = "CloudWatch 로그 그룹 보존 기간(일)"
  type        = number
  default     = 14
}
