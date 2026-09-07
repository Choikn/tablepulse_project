# 향후 공통 변수들은 CI에서 관리
provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project   = var.project_name
      ManagedBy = "Terraform"
      Purpose   = "Reconciliation"
    }
  }
}
