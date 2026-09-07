project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-8351b916fa796c80d7458dd705ef81fd258bc21a"
generator_image_tag             = "sha-8351b916fa796c80d7458dd705ef81fd258bc21a"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
