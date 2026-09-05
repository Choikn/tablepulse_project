project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Bootstrap task image. Backend and Outbox remain stopped until the selected
# Historical snapshot has initialized the private RDS instance successfully.
backend_image_tag               = "sha-4559cdfe85d82771a9092525efb3eb66b8b3a53e"
generator_image_tag             = "sha-4559cdfe85d82771a9092525efb3eb66b8b3a53e"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 0
