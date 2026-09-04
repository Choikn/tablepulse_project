output "state_bucket_name" {
  description = "Terraform remote state를 저장하는 S3 Bucket 이름"
  value       = aws_s3_bucket.terraform_state.bucket
}

output "state_bucket_arn" {
  description = "Terraform state S3 Bucket ARN"
  value       = aws_s3_bucket.terraform_state.arn
}

output "aws_account_id" {
  description = "Bootstrap을 실행한 AWS Account ID"
  value       = data.aws_caller_identity.current.account_id
}

output "github_repo" {
  description = "GitHub Repository Name"
  value       = var.github_repo
}

output "github_org" {
  description = "GitHub organization/user name"
  value       = var.github_org
}

output "github_org_id" {
  description = "GitHub organization immutable numeric ID used by the OIDC subject"
  value       = var.github_org_id
}

output "github_repo_id" {
  description = "GitHub repository immutable numeric ID used by the OIDC subject"
  value       = var.github_repo_id
}

output "github_actions_oidc_provider_arn" {
  description = "GitHub Actions OIDC provider ARN shared by CI and CD roles"
  value       = aws_iam_openid_connect_provider.github_actions.arn
}

output "github_actions_ci_role_arn" {
  description = "GitHub Actions PR Terraform Plan Role ARN"
  value       = aws_iam_role.github_actions_ci.arn
}
