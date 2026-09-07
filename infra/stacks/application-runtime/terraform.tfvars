project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-5b46592e004ce6d0a92f4885c35a138057acd547"
generator_image_tag             = "sha-5b46592e004ce6d0a92f4885c35a138057acd547"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
