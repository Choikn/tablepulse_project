# 필수
variable "project_name" {
  description = "프로젝트 이름"
  type        = string
  default     = "tablepulse"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "cidr_block" {
  description = "VPC CIDR 블록"
  type        = string
  default     = "10.0.0.0/16"
}

variable "private_subnets" {
  description = "Private subnet CIDR blocks"
  type        = list(string)

  default = [
    "10.0.1.0/24",
    "10.0.2.0/24",
  ]
}

variable "public_subnets" {
  description = "Public subnet CIDR blocks"
  type        = list(string)

  default = [
    "10.0.101.0/24",
    "10.0.102.0/24",
  ]
}

variable "enable_nat_gateway" {
  type    = bool
  default = false
}
