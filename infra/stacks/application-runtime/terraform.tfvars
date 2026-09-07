project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-b97b77a963d3783c33ce31ee365258d2ea793ce6"
generator_image_tag             = "sha-b97b77a963d3783c33ce31ee365258d2ea793ce6"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
