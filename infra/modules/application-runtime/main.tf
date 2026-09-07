locals {
  name_prefix  = "${var.project_name}-${var.environment}"
  image_uri    = "${aws_ecr_repository.backend_runtime.repository_url}:${var.backend_image_tag}"
  database_url = "postgresql+psycopg://${var.database_username}@${var.database_host}:${var.database_port}/${var.database_name}"
  common_environment = [
    { name = "PERSISTENCE_BACKEND", value = "postgres" },
    { name = "DATABASE_URL", value = local.database_url },
    { name = "TIMEZONE", value = "Asia/Seoul" },
  ]
  decision_environment = concat(local.common_environment, [
    { name = "DECISION_API_ENABLED", value = "true" },
    { name = "DEMO_OPERATIONS_ENABLED", value = tostring(var.demo_operations_enabled) },
    { name = "ENVIRONMENT", value = var.environment },
    { name = "LAKE_BUCKET_NAME", value = var.lake_bucket_name },
    { name = "ATHENA_DATABASE_NAME", value = var.athena_database_name },
    { name = "ATHENA_WORKGROUP_NAME", value = var.athena_workgroup_name },
    { name = "REALTIME_TABLE_NAME", value = var.realtime_table_name },
  ])
  database_secret = [
    {
      name      = "PGPASSWORD"
      valueFrom = "${var.database_master_secret_arn}:password::"
    }
  ]
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

resource "aws_ecr_repository" "backend_runtime" {
  name                 = "${local.name_prefix}-backend-runtime"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  tags = var.tags
}

resource "aws_ecr_repository" "generator_runtime" {
  name                 = "${local.name_prefix}-generator-runtime"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  tags = var.tags
}

resource "aws_cloudwatch_log_group" "backend" {
  name              = "/ecs/${local.name_prefix}/backend-api"
  retention_in_days = 14
  tags              = var.tags
}

resource "aws_cloudwatch_log_group" "outbox_worker" {
  name              = "/ecs/${local.name_prefix}/outbox-worker"
  retention_in_days = 14
  tags              = var.tags
}

resource "aws_cloudwatch_log_group" "realtime_producer" {
  name              = "/ecs/${local.name_prefix}/realtime-producer"
  retention_in_days = 14
  tags              = var.tags
}

resource "aws_cloudwatch_log_group" "bootstrap" {
  name              = "/ecs/${local.name_prefix}/bootstrap"
  retention_in_days = 14
  tags              = var.tags
}

resource "aws_ecs_cluster" "application" {
  name = "${local.name_prefix}-application"

  setting {
    name  = "containerInsights"
    value = "disabled"
  }

  tags = var.tags
}

data "aws_iam_policy_document" "task_execution_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "task_execution" {
  name               = "${local.name_prefix}-ecs-task-execution"
  assume_role_policy = data.aws_iam_policy_document.task_execution_assume_role.json
  tags               = var.tags
}

resource "aws_iam_role_policy_attachment" "task_execution" {
  role       = aws_iam_role.task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

data "aws_iam_policy_document" "task_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "backend_api" {
  name               = "${local.name_prefix}-backend-api"
  assume_role_policy = data.aws_iam_policy_document.task_assume_role.json
  tags               = var.tags
}

data "aws_iam_policy_document" "backend_decision_read" {
  statement {
    sid       = "ReadRealtimeState"
    effect    = "Allow"
    actions   = ["dynamodb:GetItem"]
    resources = ["arn:${data.aws_partition.current.partition}:dynamodb:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${var.realtime_table_name}"]
  }

  statement {
    sid       = "ReadGoldObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.lake_bucket_arn}/gold/*"]
  }

  statement {
    sid    = "ReadGoldCatalog"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartitions",
      "glue:BatchGetPartition",
    ]
    resources = [
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/${var.athena_database_name}",
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${var.athena_database_name}/*",
    ]
  }

  statement {
    sid    = "QueryGold"
    effect = "Allow"
    actions = [
      "athena:StartQueryExecution",
      "athena:GetQueryExecution",
      "athena:GetQueryResults",
    ]
    resources = [
      "arn:${data.aws_partition.current.partition}:athena:${var.aws_region}:${data.aws_caller_identity.current.account_id}:workgroup/${var.athena_workgroup_name}",
    ]
  }

  statement {
    sid       = "AthenaQueryResultsBucket"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation", "s3:GetBucketAcl"]
    resources = [var.lake_bucket_arn]
  }

  statement {
    sid       = "ListAthenaQueryResults"
    effect    = "Allow"
    actions   = ["s3:ListBucket", "s3:ListBucketMultipartUploads"]
    resources = [var.lake_bucket_arn]
  }

  statement {
    sid    = "AthenaQueryResultsObjects"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${var.lake_bucket_arn}/system/athena-query-results/*"]
  }
}

resource "aws_iam_role_policy" "backend_decision_read" {
  name   = "${local.name_prefix}-backend-decision-read"
  role   = aws_iam_role.backend_api.id
  policy = data.aws_iam_policy_document.backend_decision_read.json
}

resource "aws_iam_role" "outbox_worker" {
  name               = "${local.name_prefix}-outbox-worker"
  assume_role_policy = data.aws_iam_policy_document.task_assume_role.json
  tags               = var.tags
}

resource "aws_iam_role" "bootstrap" {
  name               = "${local.name_prefix}-bootstrap"
  assume_role_policy = data.aws_iam_policy_document.task_assume_role.json
  tags               = var.tags
}

data "aws_iam_policy_document" "database_secret" {
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [var.database_master_secret_arn]
  }
}

resource "aws_iam_role_policy" "task_execution_database_secret" {
  name   = "${local.name_prefix}-ecs-task-execution-database-secret"
  role   = aws_iam_role.task_execution.id
  policy = data.aws_iam_policy_document.database_secret.json
}

data "aws_iam_policy_document" "outbox_kinesis" {
  statement {
    actions   = ["kinesis:PutRecord", "kinesis:PutRecords"]
    resources = [var.kinesis_stream_arn]
  }
}

resource "aws_iam_role_policy" "outbox_kinesis" {
  name   = "${local.name_prefix}-outbox-kinesis-publish"
  role   = aws_iam_role.outbox_worker.id
  policy = data.aws_iam_policy_document.outbox_kinesis.json
}

data "aws_iam_policy_document" "bootstrap_snapshot_read" {
  statement {
    actions   = ["s3:GetObject"]
    resources = ["${var.lake_bucket_arn}/bootstrap-snapshots/*"]
  }
}

resource "aws_iam_role_policy" "bootstrap_snapshot_read" {
  name   = "${local.name_prefix}-bootstrap-snapshot-read"
  role   = aws_iam_role.bootstrap.id
  policy = data.aws_iam_policy_document.bootstrap_snapshot_read.json
}

data "aws_iam_policy_document" "bootstrap_reference_write" {
  statement {
    actions   = ["s3:PutObject"]
    resources = ["${var.lake_bucket_arn}/reference/*"]
  }
}

resource "aws_iam_role_policy" "bootstrap_reference_write" {
  name   = "${local.name_prefix}-bootstrap-reference-write"
  role   = aws_iam_role.bootstrap.id
  policy = data.aws_iam_policy_document.bootstrap_reference_write.json
}

resource "aws_security_group" "alb" {
  name        = "${local.name_prefix}-backend-alb"
  description = "Internal HTTP ingress for the TABLEPULSE Backend API"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = var.tags
}

# Keep ALB ingress rules as standalone resources.  The serving stack owns the
# Dashboard Lambda -> ALB rule; keeping the producer rule separate prevents
# the inline aws_security_group block from trying to remove that rule during a
# full application-runtime refresh.
resource "aws_vpc_security_group_ingress_rule" "alb_from_realtime_producer" {
  security_group_id            = aws_security_group.alb.id
  referenced_security_group_id = aws_security_group.realtime_producer_task.id
  from_port                   = 80
  to_port                     = 80
  ip_protocol                 = "tcp"
  description                 = "Realtime Producer to Backend ALB"
}

resource "aws_security_group" "backend_task" {
  name        = "${local.name_prefix}-backend-task"
  description = "Backend API task ingress from its ALB only"
  vpc_id      = var.vpc_id

  ingress {
    from_port       = 8000
    to_port         = 8000
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = var.tags
}

resource "aws_security_group" "outbox_worker_task" {
  name        = "${local.name_prefix}-outbox-worker-task"
  description = "Outbox Worker task with no inbound traffic"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = var.tags
}

resource "aws_security_group" "realtime_producer_task" {
  name        = "${local.name_prefix}-realtime-producer-task"
  description = "Realtime Producer task with no inbound traffic"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = var.tags
}

resource "aws_security_group" "bootstrap_task" {
  name        = "${local.name_prefix}-bootstrap-task"
  description = "One-off PostgreSQL migration and Historical Snapshot bootstrap task"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = var.tags
}

resource "aws_lb" "backend" {
  name               = "${local.name_prefix}-backend"
  internal           = true
  load_balancer_type = "application"
  security_groups    = [aws_security_group.alb.id]
  subnets            = var.private_subnet_ids

  tags = var.tags
}

resource "aws_lb_target_group" "backend" {
  name        = "${local.name_prefix}-backend"
  port        = 8000
  protocol    = "HTTP"
  target_type = "ip"
  vpc_id      = var.vpc_id

  health_check {
    enabled             = true
    path                = "/healthz"
    matcher             = "200"
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  tags = var.tags
}

resource "aws_lb_listener" "backend_http" {
  load_balancer_arn = aws_lb.backend.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.backend.arn
  }
}

resource "aws_ecs_task_definition" "backend_api" {
  family                   = "${local.name_prefix}-backend-api"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.backend_api.arn

  container_definitions = jsonencode([
    {
      name         = "backend-api"
      image        = local.image_uri
      essential    = true
      portMappings = [{ containerPort = 8000, protocol = "tcp" }]
      environment  = local.decision_environment
      secrets      = local.database_secret
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.backend.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "ecs"
        }
      }
    }
  ])

  tags = var.tags
}

resource "aws_ecs_task_definition" "outbox_worker" {
  family                   = "${local.name_prefix}-outbox-worker"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.outbox_worker.arn

  container_definitions = jsonencode([
    {
      name       = "outbox-worker"
      image      = local.image_uri
      essential  = true
      entryPoint = ["python", "backend/scripts/run_outbox_worker.py"]
      command    = ["--poll-interval", "0.25"]
      environment = concat(local.common_environment, [
        { name = "EVENT_PUBLISHER", value = "kinesis" },
        { name = "KINESIS_STREAM_NAME", value = var.kinesis_stream_name },
        { name = "AWS_REGION", value = var.aws_region },
      ])
      secrets = local.database_secret
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.outbox_worker.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "ecs"
        }
      }
    }
  ])

  tags = var.tags
}

# One-off task only; this is intentionally not an ECS Service. An operator or
# deployment workflow runs a selected Historical snapshot through RunTask before
# Backend API and Outbox Worker desired counts are raised above zero.
#
# The task reuses the Backend image, which includes stable Master seed data.
# Operators supply SNAPSHOT_S3_URI as a RunTask override for the selected
# Historical snapshot; the script downloads it before invoking the existing
# snapshot bootstrap flow.
resource "aws_ecs_task_definition" "bootstrap" {
  family                   = "${local.name_prefix}-bootstrap"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.bootstrap.arn

  container_definitions = jsonencode([
    {
      name       = "bootstrap"
      image      = local.image_uri
      essential  = true
      entryPoint = ["python", "backend/scripts/bootstrap_postgres.py"]
      environment = concat(local.common_environment, [
        { name = "MASTER_DATA_DIR", value = "/app/generator/seeds/restaurant" },
        { name = "SNAPSHOT_PATH", value = "/tmp/tablepulse-bootstrap/snapshot.json" },
      ])
      secrets = local.database_secret
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.bootstrap.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "ecs"
        }
      }
    }
  ])

  tags = var.tags
}

# One-off task for exporting the PostgreSQL Store/Area master snapshot used by
# the TRE-45 Gold smoke. It is not an ECS service; operators choose the
# snapshot id through a RunTask command override.
resource "aws_ecs_task_definition" "reference_exporter" {
  family                   = "${local.name_prefix}-reference-exporter"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.bootstrap.arn

  container_definitions = jsonencode([
    {
      name        = "reference-exporter"
      image       = local.image_uri
      essential   = true
      entryPoint  = ["python", "backend/scripts/export_reference_snapshot.py"]
      command     = ["--bucket", replace(var.lake_bucket_arn, "arn:aws:s3:::", ""), "--snapshot-id", "override", "--region", var.aws_region]
      environment = local.common_environment
      secrets     = local.database_secret
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.bootstrap.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "reference-exporter"
        }
      }
    }
  ])

  tags = var.tags
}

resource "aws_ecs_task_definition" "realtime_producer" {
  family                   = "${local.name_prefix}-realtime-producer"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.task_execution.arn

  container_definitions = jsonencode([
    {
      name      = "realtime-producer"
      image     = "${aws_ecr_repository.generator_runtime.repository_url}:${var.generator_image_tag}"
      essential = true
      environment = [
        { name = "MODE", value = "realtime" },
        { name = "BACKEND_URL", value = "http://${aws_lb.backend.dns_name}" },
        { name = "TIMEZONE", value = "Asia/Seoul" },
        { name = "SEED", value = "42" },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.realtime_producer.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "ecs"
        }
      }
    }
  ])

  tags = var.tags
}

resource "aws_ecs_service" "backend_api" {
  name            = "${local.name_prefix}-backend-api"
  cluster         = aws_ecs_cluster.application.id
  task_definition = aws_ecs_task_definition.backend_api.arn
  desired_count   = var.backend_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.public_subnet_ids
    security_groups  = [aws_security_group.backend_task.id]
    assign_public_ip = true
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.backend.arn
    container_name   = "backend-api"
    container_port   = 8000
  }

  depends_on = [aws_lb_listener.backend_http]
  tags       = var.tags
}

resource "aws_ecs_service" "outbox_worker" {
  name            = "${local.name_prefix}-outbox-worker"
  cluster         = aws_ecs_cluster.application.id
  task_definition = aws_ecs_task_definition.outbox_worker.arn
  desired_count   = var.outbox_worker_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.public_subnet_ids
    security_groups  = [aws_security_group.outbox_worker_task.id]
    assign_public_ip = true
  }

  tags = var.tags
}

resource "aws_ecs_service" "realtime_producer" {
  name            = "${local.name_prefix}-realtime-producer"
  cluster         = aws_ecs_cluster.application.id
  task_definition = aws_ecs_task_definition.realtime_producer.arn
  desired_count   = var.realtime_producer_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.public_subnet_ids
    security_groups  = [aws_security_group.realtime_producer_task.id]
    assign_public_ip = true
  }

  tags = var.tags
}
