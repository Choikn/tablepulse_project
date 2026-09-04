output "backend_ecr_repository_url" {
  value = module.application_runtime.ecr_repository_url
}

output "backend_ecr_repository_name" {
  value = module.application_runtime.ecr_repository_name
}

output "generator_ecr_repository_url" {
  value = module.application_runtime.generator_ecr_repository_url
}

output "generator_ecr_repository_name" {
  value = module.application_runtime.generator_ecr_repository_name
}

output "backend_alb_dns_name" {
  value = module.application_runtime.backend_alb_dns_name
}

output "application_ecs_cluster_name" {
  value = module.application_runtime.ecs_cluster_name
}

output "rds_postgres_address" {
  value = module.database.address
}

output "github_actions_cd_role_arn" {
  value = aws_iam_role.github_actions_cd.arn
}
