project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-c876da27c242784425478675d6469dac28523495"
generator_image_tag             = "sha-c876da27c242784425478675d6469dac28523495"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
