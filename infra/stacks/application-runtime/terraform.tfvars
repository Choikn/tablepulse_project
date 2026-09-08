project_name            = "tablepulse"
environment             = "dev"
aws_region              = "ca-central-1"
demo_operations_enabled = true

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-1f40de735c7f27381d6f707569b53958ce3e7c4b"
generator_image_tag             = "sha-1f40de735c7f27381d6f707569b53958ce3e7c4b"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 0
