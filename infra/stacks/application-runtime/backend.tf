terraform {
  backend "s3" {
    bucket       = "tablepulse-tfstate-827913617635"
    key          = "tablepulse/dev/application-runtime/terraform.tfstate"
    region       = "ca-central-1"
    use_lockfile = true
    encrypt      = true
  }
}
