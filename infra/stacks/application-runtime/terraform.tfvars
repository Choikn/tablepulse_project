project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-3d0b72ba9a515fd758c2e00f0055411534a2b836"
generator_image_tag             = "sha-3d0b72ba9a515fd758c2e00f0055411534a2b836"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
