project_name = "tablepulse"
environment  = "dev"
aws_region   = "ca-central-1"

# Bootstrap task image. Backend and Outbox remain stopped until the selected
# Historical snapshot has initialized the private RDS instance successfully.
backend_image_tag               = "bootstrap-20260904-111302"
generator_image_tag             = "sha-6dc7e82bafa2fa34302a8f495be99f7ab5d13f9d"
backend_desired_count           = 1
outbox_worker_desired_count     = 1
realtime_producer_desired_count = 0
