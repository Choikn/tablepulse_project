project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-19477d4c429f667d850214f8dbc4b6125fff5560"
generator_image_tag             = "sha-fa3776e3692e9c1aae7bd1f56bc0cbe996e64eb0"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
