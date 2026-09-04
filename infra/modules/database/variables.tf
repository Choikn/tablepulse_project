variable "project_name" {
  description = "Resource naming prefix"
  type        = string
}

variable "environment" {
  description = "Deployment environment"
  type        = string
}

variable "vpc_id" {
  description = "VPC that owns the RDS security group"
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnets used by the DB subnet group"
  type        = list(string)
}

variable "database_name" {
  description = "Initial PostgreSQL database name"
  type        = string
  default     = "restaurant"
}

variable "database_username" {
  description = "RDS PostgreSQL master username"
  type        = string
  default     = "restaurant"
}

variable "postgres_engine_version" {
  description = "Optional PostgreSQL engine version; null delegates minor version selection to RDS"
  type        = string
  default     = null
  nullable    = true
}

variable "instance_class" {
  description = "RDS instance class for the development environment"
  type        = string
  default     = "db.t4g.micro"
}

variable "tags" {
  description = "Common AWS tags"
  type        = map(string)
  default     = {}
}
