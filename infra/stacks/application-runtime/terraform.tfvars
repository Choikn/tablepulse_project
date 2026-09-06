project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Match the images currently deployed in the dev ECS services.
backend_image_tag               = "sha-8fe4131aacba26f1aa8868282d93726e21fdab4e"
generator_image_tag             = "sha-8fe4131aacba26f1aa8868282d93726e21fdab4e"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 5
