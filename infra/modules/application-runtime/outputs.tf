output "ecr_repository_url" {
  value = aws_ecr_repository.backend_runtime.repository_url
}

output "ecr_repository_name" {
  value = aws_ecr_repository.backend_runtime.name
}

output "ecr_repository_arn" {
  value = aws_ecr_repository.backend_runtime.arn
}

output "generator_ecr_repository_url" {
  value = aws_ecr_repository.generator_runtime.repository_url
}

output "generator_ecr_repository_name" {
  value = aws_ecr_repository.generator_runtime.name
}

output "generator_ecr_repository_arn" {
  value = aws_ecr_repository.generator_runtime.arn
}

output "ecs_cluster_name" {
  value = aws_ecs_cluster.application.name
}

output "backend_alb_dns_name" {
  value = aws_lb.backend.dns_name
}

output "backend_alb_security_group_id" {
  value = aws_security_group.alb.id
}

output "backend_api_service_name" {
  value = aws_ecs_service.backend_api.name
}

output "outbox_worker_service_name" {
  value = aws_ecs_service.outbox_worker.name
}

output "bootstrap_task_definition_arn" {
  description = "One-off Fargate task definition for Alembic, Master Data and Historical Snapshot bootstrap"
  value       = aws_ecs_task_definition.bootstrap.arn
}

output "reference_exporter_task_definition_arn" {
  description = "One-off Fargate task definition for exporting PostgreSQL Reference Snapshot data"
  value       = aws_ecs_task_definition.reference_exporter.arn
}

output "backend_task_security_group_id" {
  value = aws_security_group.backend_task.id
}

output "outbox_worker_task_security_group_id" {
  value = aws_security_group.outbox_worker_task.id
}

output "realtime_producer_task_security_group_id" {
  value = aws_security_group.realtime_producer_task.id
}

output "bootstrap_task_security_group_id" {
  value = aws_security_group.bootstrap_task.id
}

output "task_execution_role_arn" {
  value = aws_iam_role.task_execution.arn
}

output "backend_api_task_role_arn" {
  value = aws_iam_role.backend_api.arn
}

output "outbox_worker_task_role_arn" {
  value = aws_iam_role.outbox_worker.arn
}

output "bootstrap_task_role_arn" {
  value = aws_iam_role.bootstrap.arn
}
