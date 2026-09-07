project_name            = "tablepulse"
environment             = "dev"
aws_region              = "ca-central-1"
demo_operations_enabled = true

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-7f3b0b75ffcd26f1c199e938a1dcbcf93878bf5b"
generator_image_tag             = "sha-7f3b0b75ffcd26f1c199e938a1dcbcf93878bf5b"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 0
