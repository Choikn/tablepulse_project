data "terraform_remote_state" "foundation" {
  backend = "s3"

  config = {
    bucket = "tablepulse-tfstate-827913617635"
    key    = "tablepulse/dev/foundation/terraform.tfstate"
    region = "ca-central-1"
  }
}
