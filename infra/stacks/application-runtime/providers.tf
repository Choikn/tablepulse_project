provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project   = "TABLEPULSE"
      ManagedBy = "Terraform"
      Purpose   = "application-runtime"
    }
  }
}

# GITHUB_TOKEN is supplied only by the Terraform execution environment.
provider "github" {
  owner = data.terraform_remote_state.bootstrap.outputs.github_org
}
