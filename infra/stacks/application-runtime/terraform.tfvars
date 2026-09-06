project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-a0e6617c3fe892d50d627a04b1659fefa3bae635"
generator_image_tag             = "sha-a0e6617c3fe892d50d627a04b1659fefa3bae635"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
