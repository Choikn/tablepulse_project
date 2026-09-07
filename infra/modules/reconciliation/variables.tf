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
  description = "리소스가 배포되는 리전 (Lambda env / IAM ARN 구성)"
  type        = string
}

# --- 상위 스택이 remote state로 주입 -------------------------------------------

variable "lake_bucket_name" {
  description = "Data Lake S3 버킷 이름 (bronze/ 읽기, ops/ 쓰기)"
  type        = string
}

variable "lake_bucket_arn" {
  description = "Data Lake S3 버킷 ARN"
  type        = string
}

variable "glue_database_name" {
  description = "Bronze external table을 올릴 Glue Catalog DB (application-batch 소유)"
  type        = string
}

variable "athena_workgroup_name" {
  description = "reconciliation 쿼리를 실행할 Athena WorkGroup (application-batch 소유)"
  type        = string
}

variable "athena_query_results_uri" {
  description = "Athena 결과 위치 s3://.../system/athena-query-results/"
  type        = string
}

variable "realtime_table_name" {
  description = "Flink RECON#/WINDOW# 메타데이터가 있는 realtime DynamoDB 테이블 이름"
  type        = string
}

variable "realtime_table_arn" {
  description = "realtime DynamoDB 테이블 ARN"
  type        = string
}

variable "settlement_stream_name" {
  description = "Targeted Settlement 메시지를 발행할 Kinesis 스트림 이름"
  type        = string
}

variable "settlement_stream_arn" {
  description = "Settlement Kinesis 스트림 ARN"
  type        = string
}

# --- 튜너블 ------------------------------------------------------------------

variable "schedule_expression" {
  description = "Detect Lambda 실행 주기 (EventBridge Scheduler)"
  type        = string
  default     = "rate(5 minutes)"
}

variable "recon_target_lag_minutes" {
  description = <<-EOT
    검사 대상 윈도우를 얼마나 뒤로 잡을지(분). Flink RECON 행은 윈도우 첫 이벤트
    + (WINDOW_MS + _GRACE_MS = 10분) processing-time 타이머 후 기록되어 최악 ~T+15분.
    기본 20분으로 흡수.
  EOT
  type        = number
  default     = 20
}

variable "targeted_lookback_days" {
  description = "Targeted Settlement Bronze 쿼리가 훑는 과거 KST 일 수"
  type        = number
  default     = 3
}

variable "sfn_wait_seconds" {
  description = "Settlement 발행 후 Flink 반영을 기다리는 시간(초)"
  type        = number
  default     = 150
}

variable "lambda_runtime" {
  description = "Lambda Python 런타임 (boto3 제공 버전)"
  type        = string
  default     = "python3.12"
}

variable "log_retention_days" {
  description = "CloudWatch 로그 그룹 보존 기간(일)"
  type        = number
  default     = 14
}


# DEV
variable "schedule_state" {
  description = "detect 5분 스케줄 활성화 여부 (dev에선 DISABLED 권장) or ENABLED"
  type        = string
  default     = "ENABLED"
}
