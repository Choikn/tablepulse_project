project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-03a2fc87eec178719d4985d6296b4a8f9ec2e895"
generator_image_tag             = "sha-03a2fc87eec178719d4985d6296b4a8f9ec2e895"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
