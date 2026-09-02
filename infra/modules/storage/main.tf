locals {
  lake_bucket_name = var.lake_bucket_name != "" ? var.lake_bucket_name : "${var.project_name}-lake"
}

########################################
# Data Lake S3 버킷 — Bronze/Silver/Gold를 prefix로 담는 단일 버킷
# 이 티켓(TRE-24)에서는 realtime 경로가 bronze/ prefix만 채운다.
########################################

resource "aws_s3_bucket" "lake" {
  bucket        = local.lake_bucket_name
  force_destroy = var.lake_bucket_force_destroy
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
