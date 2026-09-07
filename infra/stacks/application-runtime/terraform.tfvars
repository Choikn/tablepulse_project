project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-b631aa0b5898658ea3d4c33c9c4c7387a0b62d27"
generator_image_tag             = "sha-b631aa0b5898658ea3d4c33c9c4c7387a0b62d27"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
