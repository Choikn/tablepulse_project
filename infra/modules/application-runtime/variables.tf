variable "project_name" {
  type = string
}

variable "environment" {
  type = string
}

variable "demo_operations_enabled" {
  description = "Enable guarded synthetic replenishment operations (dev/demo only)"
  type        = bool
  default     = false
}

variable "aws_region" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "public_subnet_ids" {
  description = "Public subnets for ECS tasks with public IP-based egress"
  type        = list(string)
}

variable "private_subnet_ids" {
  description = "Private subnets for the internal Application Load Balancer"
  type        = list(string)
}

variable "database_host" {
  type = string
}

variable "database_port" {
  type = number
}

variable "database_name" {
  type = string
}

variable "database_username" {
  type = string
}

variable "database_master_secret_arn" {
  type      = string
  sensitive = true
}

variable "kinesis_stream_name" {
  type = string
}

variable "kinesis_stream_arn" {
  type = string
}

variable "lake_bucket_arn" {
  description = "Data lake bucket ARN; Bootstrap task reads completed Historical snapshots from its bootstrap prefix"
  type        = string
}

variable "lake_bucket_name" {
  description = "Data Lake S3 버킷 이름 (Decision API baseline pointer 조회용)"
  type        = string
}

variable "athena_database_name" {
  description = "Decision API가 사용하는 Glue/Athena database 이름"
  type        = string
}

variable "athena_workgroup_name" {
  description = "Decision API가 사용하는 Athena WorkGroup 이름"
  type        = string
}

variable "realtime_table_name" {
  description = "Realtime inventory state DynamoDB table 이름"
  type        = string
}

variable "backend_image_tag" {
  description = "Immutable ECR image tag to deploy; replace bootstrap before scaling services above zero"
  type        = string
  default     = "bootstrap"
}

variable "generator_image_tag" {
  description = "Immutable Generator image tag for the Realtime Producer task definition"
  type        = string
  default     = "bootstrap"
}

variable "backend_desired_count" {
  description = "Keep zero until migration/master/snapshot bootstrap is complete"
  type        = number
  default     = 0
}

variable "outbox_worker_desired_count" {
  description = "Keep zero until migration/master/snapshot bootstrap is complete"
  type        = number
  default     = 0
}

variable "realtime_producer_desired_count" {
  description = "Keep zero until Backend API bootstrap and image publishing are complete"
  type        = number
  default     = 0
}

variable "tags" {
  type    = map(string)
  default = {}
}
