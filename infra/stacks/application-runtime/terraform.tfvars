project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-b553caccb6ab17d278ddd12cdb35d2eadeaa16f2"
generator_image_tag             = "sha-b553caccb6ab17d278ddd12cdb35d2eadeaa16f2"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
