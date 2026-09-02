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
