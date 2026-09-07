project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-24209dd781296ab5e87df4e93645120cf0aac386"
generator_image_tag             = "sha-24209dd781296ab5e87df4e93645120cf0aac386"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
