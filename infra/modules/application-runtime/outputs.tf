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

output "backend_api_service_name" {
  value = aws_ecs_service.backend_api.name
}

output "outbox_worker_service_name" {
  value = aws_ecs_service.outbox_worker.name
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
