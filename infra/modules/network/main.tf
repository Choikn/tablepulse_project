data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs = slice(data.aws_availability_zones.available.names, 0, 2)
}

# VPC 모듈 - 우리 서비스가 살 네트워크(동네)를 만든다
# 공식 registry 모듈을 얇게 감싸서 사용 (직접 처음부터 짜면 코드가 너무 길어짐)

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.8"

  name = "${var.project_name}-vpc"
  cidr = var.cidr_block

  # us-west-1은 가용영역이 a, c 두 개뿐 (b 없음)
  azs             = local.azs
  private_subnets = var.private_subnets
  public_subnets  = var.public_subnets

  enable_nat_gateway = var.enable_nat_gateway

  tags = {
    Project = var.project_name
  }
}
