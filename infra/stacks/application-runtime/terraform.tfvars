project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-21b1cfeb111cc23670eea4aab5cd15e4bd55df2e"
generator_image_tag             = "sha-21b1cfeb111cc23670eea4aab5cd15e4bd55df2e"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
