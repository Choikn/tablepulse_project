variable "project_name" {
  description = "프로젝트 이름"
  type        = string
}

variable "environment" {
  description = "배포 환경"
  type        = string
}

variable "silver_etl_lambda_function_name" {
  description = "Alarm 대상 Silver ETL Lambda 함수 이름(AWS/Lambda 메트릭의 FunctionName dimension)"
  type        = string
}

variable "silver_batch_state_machine_arn" {
  description = "Alarm 대상 daily Silver batch(EXPRESS) Step Functions ARN(AWS/States 메트릭의 StateMachineArn dimension)"
  type        = string
}

variable "historical_rebuild_state_machine_arn" {
  description = "Alarm 대상 Historical subset rebuild(STANDARD) Step Functions ARN"
  type        = string
}

variable "periodic_gold_lambda_function_name" {
  description = "Alarm 대상 Periodic Gold Lambda 함수 이름(AWS/Lambda 메트릭의 FunctionName dimension)"
  type        = string
}
