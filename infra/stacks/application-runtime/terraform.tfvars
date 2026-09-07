project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-5119138a12d9879b4d7e0a23d6deb0f4020962ca"
generator_image_tag             = "sha-5119138a12d9879b4d7e0a23d6deb0f4020962ca"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
