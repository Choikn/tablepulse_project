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

variable "silver_etl_lambda_arn" {
  description = "compute 모듈의 Silver ETL Lambda ARN"
  type        = string
}

variable "periodic_gold_lambda_arn" {
  description = "Periodic Gold Lambda ARN invoked after Silver succeeds"
  type        = string
}

variable "silver_batch_schedule_expression" {
  description = <<-EOT
    TRE-26 Silver 배치를 자동 실행할 EventBridge Scheduler cron/rate
    표현식. 팀 확정: 하루 2회, KST 15시(점심 세션 마감 후)/22시(영업
    마감 21:30 이후) - 두 실행 모두 "오늘" 날짜를 다시 스캔한다
    (silver_etl/handler.py의 _default_target_date 참고). 필요하면
    이 변수를 override해서 값을 바꿀 수 있다.
  EOT
  type        = string
  default     = "cron(0 15,22 * * ? *)"
}

variable "silver_batch_schedule_timezone" {
  description = "schedule_expression을 해석할 기준 타임존. Silver ETL Lambda의 target_date 기본값 계산(KST 기준 오늘)과 맞춰 기본은 Asia/Seoul."
  type        = string
  default     = "Asia/Seoul"
}
