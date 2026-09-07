project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-b45bf44b2e74fe8b15182d9c09fa54c8f5e87381"
generator_image_tag             = "sha-b45bf44b2e74fe8b15182d9c09fa54c8f5e87381"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
