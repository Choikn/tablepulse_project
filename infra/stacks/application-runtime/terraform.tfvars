project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-2455f7bc9a9e3f1c63b45e6b228f504741a493e9"
generator_image_tag             = "sha-2455f7bc9a9e3f1c63b45e6b228f504741a493e9"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
