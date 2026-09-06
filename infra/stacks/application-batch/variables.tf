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

variable "silver_batch_schedule_expression" {
  description = <<-EOT
    TRE-26 Silver 배치 EventBridge Scheduler cron/rate 표현식. 팀 확정:
    하루 2회, KST 15시/22시 - 두 실행 모두 "오늘" 날짜를 다시 스캔한다
    (silver_etl/handler.py의 _default_target_date 참고).
  EOT
  type        = string
  default     = "cron(0 15,22 * * ? *)"
}

variable "silver_batch_schedule_timezone" {
  description = "schedule_expression 기준 타임존 (기본 Asia/Seoul - Silver ETL Lambda의 target_date 기본값 계산 기준과 동일)"
  type        = string
  default     = "Asia/Seoul"
}

variable "silver_etl_image_tag" {
  description = "Silver ETL Lambda에 배포할 ECR image tag. smoke/replay는 immutable-style tag를 사용한다."
  type        = string
  default     = "latest"
}

variable "periodic_gold_image_tag" {
  description = "Periodic Gold Lambda image tag already pushed to ECR"
  type        = string
  default     = "latest"
}
