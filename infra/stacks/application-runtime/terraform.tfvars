project_name            = "tablepulse"
environment             = "dev"
aws_region              = "ca-central-1"
demo_operations_enabled = true

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-36c3c0cf4a436377908b3c3892d942ee58ac2ee7"
generator_image_tag             = "sha-36c3c0cf4a436377908b3c3892d942ee58ac2ee7"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 0
