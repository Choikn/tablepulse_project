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

variable "github_org" {
  description = "GitHub organization/user"
  type        = string
  default     = "de-ai-project-team"
}

variable "github_repo" {
  description = "GitHub repository name"
  type        = string
  default     = "tablepulse"
}

variable "github_org_id" {
  description = "GitHub organization의 불변 숫자 ID (OIDC sub claim 검증용)"
  type        = string
  default     = "310942235"
}

variable "github_repo_id" {
  description = "GitHub repository의 불변 숫자 ID (OIDC sub claim 검증용)"
  type        = string
  default     = "1349404686"
}
