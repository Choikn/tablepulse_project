project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-84c6d10b2a178096b3acb0774e6fafa2671a569e"
generator_image_tag             = "sha-84c6d10b2a178096b3acb0774e6fafa2671a569e"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
