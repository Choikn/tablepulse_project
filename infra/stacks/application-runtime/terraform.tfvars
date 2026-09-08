project_name            = "tablepulse"
environment             = "dev"
aws_region              = "ca-central-1"
demo_operations_enabled = true

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-f0971592568e5dda3edb6e4a2324ef667f52d002"
generator_image_tag             = "sha-f0971592568e5dda3edb6e4a2324ef667f52d002"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 0
