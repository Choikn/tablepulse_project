terraform {
  backend "s3" {
    bucket       = "tablepulse-tfstate-827913617635" # AWS 계정 ID로 고유성 확보
    key          = "tablepulse/dev/application-batch/terraform.tfstate"
    region       = "ca-central-1"
    use_lockfile = true
    encrypt      = true
  }
}
