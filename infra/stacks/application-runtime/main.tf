data "terraform_remote_state" "bootstrap" {
  backend = "s3"

  config = {
    bucket = var.state_bucket_name
    key    = "${var.project_name}/bootstrap/terraform.tfstate"
    region = var.aws_region
  }
}

data "terraform_remote_state" "foundation" {
  backend = "s3"

  config = {
    bucket = var.state_bucket_name
    key    = "${var.project_name}/${var.environment}/foundation/terraform.tfstate"
    region = var.aws_region
  }
}

data "terraform_remote_state" "realtime" {
  backend = "s3"

  config = {
    bucket = var.state_bucket_name
    key    = "${var.project_name}/${var.environment}/realtime/terraform.tfstate"
    region = var.aws_region
  }
}

data "terraform_remote_state" "batch" {
  backend = "s3"

  config = {
    bucket = var.state_bucket_name
    key    = "${var.project_name}/${var.environment}/application-batch/terraform.tfstate"
    region = var.aws_region
  }
}

# The realtime stack predates an exported ARN for the Managed Flink service
# role. Read that existing role by its conventionally stable name so the CD
# role can be scoped without creating a second resource or state dependency.
data "aws_iam_role" "realtime_flink" {
  name = "${var.project_name}-realtime-flink"
}

locals {
  application_tags = {
    Project     = "TABLEPULSE"
    Environment = var.environment
    ManagedBy   = "Terraform"
    Stack       = "application-runtime"
  }
  # The realtime state was created before the EFO ARN output was introduced.
  # Reconstruct the provider's stable consumer ARN pattern from the existing
  # stream ARN and the resource naming convention; the suffix is the AWS
  # registration timestamp.
  flink_events_efo_consumer_arn_pattern = "${data.terraform_remote_state.realtime.outputs.kinesis_stream_arn}/consumer/${var.project_name}-realtime-efo:*"
}

module "database" {
  source = "../../modules/database"

  project_name       = var.project_name
  environment        = var.environment
  vpc_id             = data.terraform_remote_state.foundation.outputs.vpc_id
  private_subnet_ids = data.terraform_remote_state.foundation.outputs.private_subnet_ids
  tags               = local.application_tags
}

module "application_runtime" {
  source = "../../modules/application-runtime"

  project_name                    = var.project_name
  environment                     = var.environment
  demo_operations_enabled         = var.demo_operations_enabled
  aws_region                      = var.aws_region
  vpc_id                          = data.terraform_remote_state.foundation.outputs.vpc_id
  public_subnet_ids               = data.terraform_remote_state.foundation.outputs.public_subnet_ids
  private_subnet_ids              = data.terraform_remote_state.foundation.outputs.private_subnet_ids
  database_host                   = module.database.address
  database_port                   = module.database.port
  database_name                   = module.database.database_name
  database_username               = module.database.database_username
  database_master_secret_arn      = module.database.master_user_secret_arn
  kinesis_stream_name             = data.terraform_remote_state.realtime.outputs.kinesis_stream_name
  kinesis_stream_arn              = data.terraform_remote_state.realtime.outputs.kinesis_stream_arn
  lake_bucket_arn                 = data.terraform_remote_state.realtime.outputs.lake_bucket_arn
  lake_bucket_name                = data.terraform_remote_state.realtime.outputs.lake_bucket_name
  athena_database_name            = data.terraform_remote_state.batch.outputs.glue_database_name
  athena_workgroup_name           = data.terraform_remote_state.batch.outputs.athena_workgroup_name
  realtime_table_name             = data.terraform_remote_state.realtime.outputs.realtime_table_name
  backend_image_tag               = var.backend_image_tag
  generator_image_tag             = var.generator_image_tag
  backend_desired_count           = var.backend_desired_count
  outbox_worker_desired_count     = var.outbox_worker_desired_count
  realtime_producer_desired_count = var.realtime_producer_desired_count
  tags                            = local.application_tags
}

resource "aws_vpc_security_group_ingress_rule" "postgres_from_backend_api" {
  security_group_id            = module.database.security_group_id
  referenced_security_group_id = module.application_runtime.backend_task_security_group_id
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  description                  = "PostgreSQL from Backend API ECS tasks"
}

resource "aws_vpc_security_group_ingress_rule" "postgres_from_outbox_worker" {
  security_group_id            = module.database.security_group_id
  referenced_security_group_id = module.application_runtime.outbox_worker_task_security_group_id
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  description                  = "PostgreSQL from Outbox Worker ECS tasks"
}

resource "aws_vpc_security_group_ingress_rule" "postgres_from_bootstrap_task" {
  security_group_id            = module.database.security_group_id
  referenced_security_group_id = module.application_runtime.bootstrap_task_security_group_id
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  description                  = "PostgreSQL from one-off Bootstrap ECS tasks"
}
