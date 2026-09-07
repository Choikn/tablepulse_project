project_name            = "tablepulse"
environment             = "dev"
aws_region              = "ca-central-1"
demo_operations_enabled = true

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-9c03bc1dbd2656e8b4f5301cc68b1fba7c470aa2"
generator_image_tag             = "sha-9c03bc1dbd2656e8b4f5301cc68b1fba7c470aa2"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 0
