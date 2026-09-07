project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-d25456158eb8ebac8e088714ac9ab9f3d3fad18d"
generator_image_tag             = "sha-d25456158eb8ebac8e088714ac9ab9f3d3fad18d"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
