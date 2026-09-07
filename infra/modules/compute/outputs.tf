output "lambda_execution_role_arn" {
  value = aws_iam_role.lambda_execution.arn
}

output "silver_etl_function_name" {
  value = aws_lambda_function.silver_etl.function_name
}

output "silver_etl_function_arn" {
  value = aws_lambda_function.silver_etl.arn
}

output "silver_etl_ecr_repository_url" {
  value = aws_ecr_repository.silver_etl.repository_url
}

output "periodic_gold_function_arn" {
  value = aws_lambda_function.periodic_gold.arn
}

output "periodic_gold_function_name" {
  value = aws_lambda_function.periodic_gold.function_name
}

output "periodic_gold_ecr_repository_url" {
  value = aws_ecr_repository.periodic_gold.repository_url
}
