project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-da8b52877e274516fc362def34b504b0ca84b69c"
generator_image_tag             = "sha-da8b52877e274516fc362def34b504b0ca84b69c"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
