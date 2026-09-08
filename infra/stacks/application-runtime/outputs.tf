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

output "bootstrap_task_definition_arn" {
  description = "RunTask target for RDS migration, Master Data and Historical Snapshot bootstrap"
  value       = module.application_runtime.bootstrap_task_definition_arn
}

output "reference_exporter_task_definition_arn" {
  description = "RunTask target for TRE-45 PostgreSQL Reference Snapshot export"
  value       = module.application_runtime.reference_exporter_task_definition_arn
}

output "rds_postgres_address" {
  value = module.database.address
}

output "github_actions_cd_role_arn" {
  value = aws_iam_role.github_actions_cd.arn
}

output "github_actions_runtime_deploy_role_arn" {
  value = aws_iam_role.github_actions_runtime_deploy.arn
}

output "frontend_github_actions_role_arn" {
  value = aws_iam_role.frontend_github_actions_deploy.arn
}
