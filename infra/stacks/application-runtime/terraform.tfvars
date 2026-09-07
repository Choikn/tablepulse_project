project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-91809e639dfef7e84d065687d9f60d1117306c06"
generator_image_tag             = "sha-91809e639dfef7e84d065687d9f60d1117306c06"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
