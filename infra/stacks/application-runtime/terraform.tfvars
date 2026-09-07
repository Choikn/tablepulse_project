project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-8cc214b0b0be524973cac72b9d3490aa16611092"
generator_image_tag             = "sha-8cc214b0b0be524973cac72b9d3490aa16611092"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
