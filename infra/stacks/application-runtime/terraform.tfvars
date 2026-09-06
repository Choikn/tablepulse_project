project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-682adfacb55be1e7a43cbaba871b085044f91fa5"
generator_image_tag             = "sha-682adfacb55be1e7a43cbaba871b085044f91fa5"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
