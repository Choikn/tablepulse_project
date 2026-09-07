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

variable "lake_lambda_policy_arn" {
  description = "TRE-44 batch_lake_execution IAM policy ARN (S3 Bronze/Silver/Glue Catalog 권한 재사용)"
  type        = string
}

variable "glue_database_name" {
  description = "Silver Iceberg 테이블이 등록된 Glue Catalog Database 이름"
  type        = string
}

variable "lake_bucket_name" {
  description = "Data Lake S3 버킷 이름"
  type        = string
}

variable "silver_etl_image_tag" {
  description = "Silver ETL Lambda 컨테이너 이미지 태그 (ECR에 docker push한 태그와 일치해야 함)"
  type        = string
  default     = "latest"
}

variable "periodic_gold_image_tag" {
  description = "Periodic Gold Lambda container image tag"
  type        = string
  default     = "latest"
}

variable "athena_workgroup_name" {
  description = "Athena WorkGroup used by Periodic Gold"
  type        = string
}

variable "realtime_table_arn" {
  description = "Existing DynamoDB realtime serving table ARN for Gold materialization"
  type        = string
}

variable "realtime_table_name" {
  description = "Existing DynamoDB realtime serving table name"
  type        = string
}

variable "settlement_stream_arn" {
  description = "Existing Kinesis stream used for authoritative inventory settlement messages"
  type        = string
}

variable "settlement_stream_name" {
  description = "Existing Kinesis settlement stream name"
  type        = string
}
