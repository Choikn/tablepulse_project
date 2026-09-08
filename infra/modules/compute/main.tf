# TRE-26 Silver ETL Lambda
#
# 원래는 IdempotencyCheck(DynamoDB ledger) + SilverETL 2단계였는데,
# 각 Silver Iceberg Fact 테이블 schema에 identifier_field_ids를 지정해두고
# pyiceberg의 Table.upsert()를 쓰면 "동일 event_id 재처리 방지"를 Iceberg
# 테이블 자체가 보장해준다. 그래서 별도 idempotency ledger/Lambda 없이
# Silver ETL Lambda 하나가 Bronze를 읽어서 바로 upsert까지 담당한다.
#
# 실행 role은 batch_lake_execution policy(TRE-44, application-batch 스택에서
# 전달받음)의 S3 Bronze/Silver/Glue Catalog statement를 그대로 재사용한다.
#
# pyiceberg + pyarrow는 네이티브 바이너리 포함이라 압축 해제 시 Zip Lambda의
# 250MB 한도를 넘기 때문에 컨테이너 이미지(ECR, 최대 10GB)로 배포한다.
# 이미지는 로컬에서 docker build/push로 ECR에 올린 뒤에만 Lambda가 정상적으로
# 만들어진다 - README/작업 안내 참고.

data "aws_partition" "current" {}

resource "aws_iam_role" "lambda_execution" {
  name = "${var.project_name}-${var.environment}-silver-lambda-execution"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = "lambda.amazonaws.com" }
        Action    = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "lake_execution" {
  role       = aws_iam_role.lambda_execution.name
  policy_arn = var.lake_lambda_policy_arn
}

resource "aws_iam_role_policy_attachment" "basic_execution" {
  role       = aws_iam_role.lambda_execution.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "gold_serving_materialization" {
  name = "${var.project_name}-${var.environment}-gold-serving-materialization"
  role = aws_iam_role.lambda_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "MaterializeGoldServingRows"
        Effect   = "Allow"
        Action   = ["dynamodb:BatchWriteItem"]
        Resource = var.realtime_table_arn
      },
      {
        Sid      = "ReadInventorySettlementCursor"
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem"]
        Resource = var.realtime_table_arn
      },
      {
        Sid      = "PublishPeriodicSettlements"
        Effect   = "Allow"
        Action   = ["kinesis:PutRecord", "kinesis:PutRecords"]
        Resource = var.settlement_stream_arn
      }
    ]
  })
}

# ---------------------------------------------------------------------------
# Silver ETL Lambda (컨테이너 이미지 - pyiceberg/pyarrow)
# ---------------------------------------------------------------------------
resource "aws_ecr_repository" "silver_etl" {
  name                 = "${var.project_name}-${var.environment}-silver-etl"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_lambda_function" "silver_etl" {
  function_name = "${var.project_name}-${var.environment}-silver-etl"
  role          = aws_iam_role.lambda_execution.arn
  package_type  = "Image"
  image_uri     = "${aws_ecr_repository.silver_etl.repository_url}:${var.silver_etl_image_tag}"
  # Historical candidate build is bounded-memory but still scans a complete
  # run. The measured legacy replay was ~543 seconds, so leave recovery room
  # without changing the normal scheduled batch semantics.
  timeout     = 900
  memory_size = 1024

  environment {
    variables = {
      GLUE_DATABASE_NAME = var.glue_database_name
      LAKE_BUCKET_NAME   = var.lake_bucket_name
    }
  }

  # image_uri가 가리키는 태그가 ECR에 실제로 push되기 전까지는 apply가
  # 이 리소스에서 실패한다(정상) - aws_ecr_repository만 먼저 만들어지고,
  # 로컬에서 docker build/push로 이미지를 올린 뒤 다시 apply해야 한다.
}

# Periodic Gold uses a separate lightweight image because the Silver image is
# intentionally dedicated to PyIceberg. Both CLI and Lambda invoke the shared
# backend/scripts/run_periodic_gold.py implementation.
resource "aws_ecr_repository" "periodic_gold" {
  name                 = "${var.project_name}-${var.environment}-periodic-gold"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_lambda_function" "periodic_gold" {
  function_name = "${var.project_name}-${var.environment}-periodic-gold"
  role          = aws_iam_role.lambda_execution.arn
  package_type  = "Image"
  image_uri     = "${aws_ecr_repository.periodic_gold.repository_url}:${var.periodic_gold_image_tag}"
  timeout       = 900
  memory_size   = 512

  environment {
    variables = {
      GLUE_DATABASE_NAME    = var.glue_database_name
      LAKE_BUCKET_NAME      = var.lake_bucket_name
      ATHENA_WORKGROUP_NAME = var.athena_workgroup_name
      REALTIME_TABLE_NAME   = var.realtime_table_name
      SETTLEMENT_STREAM_NAME = var.settlement_stream_name
    }
  }
}
