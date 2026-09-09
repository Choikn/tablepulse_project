locals {
  name_prefix = "${var.project_name}-${var.environment}"

  analytics_enabled = var.glue_database_name != "" && var.athena_workgroup_arn != ""

  lambda_env = {
    STORE_ID                     = var.store_id
    REALTIME_TABLE_NAME          = var.realtime_table_name
    LAKE_BUCKET                  = var.lake_bucket_name
    REFERENCE_KEY                = var.reference_s3_key
    BEDROCK_REGION               = var.bedrock_region
    BEDROCK_MODEL                = var.bedrock_model
    BEDROCK_GUARDRAIL_ID         = var.bedrock_guardrail_id
    BEDROCK_GUARDRAIL_VERSION    = var.bedrock_guardrail_version
    ANALYTICS_ENABLED            = tostring(local.analytics_enabled)
    ATHENA_WORKGROUP             = var.athena_workgroup_name
    ATHENA_OUTPUT_URI            = var.athena_query_results_uri
    GLUE_DATABASE                = var.glue_database_name
    DECISION_API_BASE_URL        = var.decision_api_base_url
    DECISION_API_TIMEOUT_SECONDS = tostring(var.decision_api_timeout_seconds)
    BACKEND_API_BASE_URL         = var.decision_api_base_url
  }

  ops_env = {
    STORE_ID               = var.store_id
    LAKE_BUCKET            = var.lake_bucket_name
    REFERENCE_KEY          = var.reference_s3_key
    REALTIME_TABLE_NAME    = var.realtime_table_name
    API_ID                 = aws_apigatewayv2_api.api.id
    EVENTS_STREAM_NAME     = var.events_stream_name
    SETTLEMENT_STREAM_NAME = var.settlement_stream_name
    FIREHOSE_STREAM_NAME   = var.firehose_stream_name
    FLINK_APPLICATION_NAME = var.flink_application_name
    OPS_LOOKBACK_DAYS      = tostring(var.ops_lookback_days)
    OPS_API_KEY            = var.ops_api_key
  }
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

resource "aws_security_group" "dashboard_vpc" {
  count       = var.vpc_id != "" ? 1 : 0
  name        = "${local.name_prefix}-dashboard-lambda"
  description = "Dashboard Lambda egress to the internal backend ALB"
  vpc_id      = var.vpc_id
  egress {
    from_port       = 80
    to_port         = 80
    protocol        = "tcp"
    security_groups = var.backend_alb_security_group_id != "" ? [var.backend_alb_security_group_id] : []
  }
  egress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
  tags = { Project = var.project_name, Environment = var.environment }
}

resource "aws_vpc_security_group_ingress_rule" "backend_from_dashboard" {
  count                        = var.vpc_id != "" && var.backend_alb_security_group_id != "" ? 1 : 0
  security_group_id            = var.backend_alb_security_group_id
  referenced_security_group_id = aws_security_group.dashboard_vpc[0].id
  from_port                    = 80
  to_port                      = 80
  ip_protocol                  = "tcp"
}

########################################
# S3 — React 정적 사이트 버킷 (private, CloudFront OAC로만 접근)
# 빌드 산출물은 사용자가 직접 aws s3 sync 로 업로드
########################################

resource "aws_s3_bucket" "site" {
  bucket = "${local.name_prefix}-store-ui"
}

resource "aws_s3_bucket_public_access_block" "site" {
  bucket                  = aws_s3_bucket.site.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "site" {
  bucket = aws_s3_bucket.site.id
  versioning_configuration {
    status = "Enabled"
  }
}

########################################
# Lambda 패키지 (boto3만 사용 → 의존성 zip 없음)
########################################

data "archive_file" "lambda" {
  type        = "zip"
  source_dir  = "${path.module}/src"
  output_path = "${path.module}/build/serving_lambda.zip"
}

########################################
# Lambda 공용 실행 role (dashboard + ask 공유)
########################################

resource "aws_iam_role" "lambda" {
  name = "${local.name_prefix}-serving-lambda"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

data "aws_iam_policy_document" "lambda" {
  statement {
    sid    = "ManageVpcNetworkInterfaces"
    effect = "Allow"
    actions = [
      "ec2:CreateNetworkInterface",
      "ec2:DescribeNetworkInterfaces",
      "ec2:DeleteNetworkInterface",
    ]
    resources = ["*"]
  }

  statement {
    sid       = "ReadRealtimeProjection"
    effect    = "Allow"
    actions   = ["dynamodb:Query", "dynamodb:GetItem", "dynamodb:BatchGetItem"]
    resources = [var.realtime_table_arn, "${var.realtime_table_arn}/index/*"]
  }

  statement {
    sid       = "ReadReferenceFile"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.lake_bucket_arn}/reference/serving/*"]
  }

  # Ops Traceability 뷰: ops/ 감사 JSONL 읽기 + 컴포넌트 상태 메트릭
  statement {
    sid       = "ReadOpsAudit"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.lake_bucket_arn}/ops/*"]
  }

  statement {
    sid       = "ListOpsPrefix"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [var.lake_bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["ops/*"]
    }
  }

  statement {
    sid       = "ListBronzePrefix"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [var.lake_bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["bronze/*"]
    }
  }

  statement {
    sid       = "ComponentMetrics"
    effect    = "Allow"
    actions   = ["cloudwatch:GetMetricData"]
    resources = ["*"]
  }

  # Bedrock 모델 호출.
  # - direct(기본): bedrock_region 의 foundation-model ARN 하나
  # - cross-region profile: profile ARN(호출 리전) + 라우팅 리전들의 foundation-model ARN
  statement {
    sid    = "InvokeBedrock"
    effect = "Allow"
    actions = [
      "bedrock:InvokeModel",
      "bedrock:InvokeModelWithResponseStream",
    ]
    resources = var.bedrock_use_inference_profile ? concat(
      [
        "arn:${data.aws_partition.current.partition}:bedrock:${var.bedrock_region}:${data.aws_caller_identity.current.account_id}:inference-profile/${var.bedrock_model}",
      ],
      [
        for r in var.bedrock_profile_route_regions :
        "arn:${data.aws_partition.current.partition}:bedrock:${r}::foundation-model/${replace(var.bedrock_model, "/^[a-z]+\\./", "")}"
      ],
      ) : [
      "arn:${data.aws_partition.current.partition}:bedrock:${var.bedrock_region}::foundation-model/${var.bedrock_model}",
    ]
  }

  dynamic "statement" {
    for_each = var.bedrock_guardrail_id != "" ? [1] : []
    content {
      sid       = "ApplyBedrockGuardrail"
      effect    = "Allow"
      actions   = ["bedrock:ApplyGuardrail"]
      resources = ["arn:${data.aws_partition.current.partition}:bedrock:${var.bedrock_region}:${data.aws_caller_identity.current.account_id}:guardrail/${var.bedrock_guardrail_id}"]
    }
  }

  dynamic "statement" {
    for_each = local.analytics_enabled ? [1] : []
    content {
      sid    = "AthenaAnalytics"
      effect = "Allow"
      actions = [
        "athena:StartQueryExecution",
        "athena:GetQueryExecution",
        "athena:GetQueryResults",
        "athena:StopQueryExecution",
      ]
      resources = [var.athena_workgroup_arn]
    }
  }

  dynamic "statement" {
    for_each = local.analytics_enabled ? [1] : []
    content {
      sid    = "GlueRead"
      effect = "Allow"
      actions = [
        "glue:GetTable", "glue:GetTables", "glue:GetDatabase",
        "glue:GetPartitions", "glue:BatchGetPartition",
      ]
      resources = [
        "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
        "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/${var.glue_database_name}",
        "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${var.glue_database_name}/*",
      ]
    }
  }

  dynamic "statement" {
    for_each = local.analytics_enabled ? [1] : []
    content {
      sid    = "AthenaResultsS3"
      effect = "Allow"
      actions = [
        "s3:GetObject", "s3:PutObject", "s3:GetBucketLocation", "s3:ListBucket",
      ]
      resources = [
        var.lake_bucket_arn,
        "${var.lake_bucket_arn}/system/athena-query-results/*",
        "${var.lake_bucket_arn}/bronze/*",
      ]
    }
  }
}

resource "aws_iam_role_policy" "lambda" {
  name   = "${local.name_prefix}-serving-lambda"
  role   = aws_iam_role.lambda.id
  policy = data.aws_iam_policy_document.lambda.json
}

# Dedicated role for the low-latency decision route.  Deliberately excludes
# Athena/Glue permissions so a request cannot fall back to analytical queries.
resource "aws_iam_role" "decision" {
  name = "${local.name_prefix}-decision-lambda"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "decision_basic" {
  role       = aws_iam_role.decision.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

data "aws_iam_policy_document" "decision" {
  statement {
    sid       = "ReadRealtimeAndGoldServing"
    effect    = "Allow"
    actions   = ["dynamodb:GetItem", "dynamodb:Query"]
    resources = [var.realtime_table_arn, "${var.realtime_table_arn}/index/*"]
  }

  statement {
    sid       = "ReadReferenceFile"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${var.lake_bucket_arn}/reference/serving/*"]
  }
}

resource "aws_iam_role_policy" "decision" {
  name   = "${local.name_prefix}-decision-lambda"
  role   = aws_iam_role.decision.id
  policy = data.aws_iam_policy_document.decision.json
}

########################################
# Lambda 함수 2개 (같은 zip, 다른 handler)
########################################

resource "aws_cloudwatch_log_group" "lambda" {
  for_each          = toset(["dashboard", "ask", "ops", "decision", "purchase-order", "purchase-order-receive"])
  name              = "/aws/lambda/${local.name_prefix}-store-${each.key}"
  retention_in_days = var.log_retention_days
}

resource "aws_lambda_function" "dashboard" {
  function_name    = "${local.name_prefix}-store-dashboard"
  role             = aws_iam_role.lambda.arn
  runtime          = var.lambda_runtime
  handler          = "handler_dashboard.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  # The Decision API performs several realtime/reference reads and can take
  # ~24s in the dev data set. Leave headroom for the VPC/ALB hop while keeping
  # the dashboard request bounded.
  timeout     = 45
  memory_size = 256

  dynamic "vpc_config" {
    for_each = var.vpc_id != "" ? [1] : []
    content {
      subnet_ids         = var.private_subnet_ids
      security_group_ids = [aws_security_group.dashboard_vpc[0].id]
    }
  }

  environment {
    variables = local.lambda_env
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda["dashboard"].name
  }

  depends_on = [aws_iam_role_policy.lambda]
}

resource "aws_lambda_function" "ask" {
  function_name    = "${local.name_prefix}-store-ask"
  role             = aws_iam_role.lambda.arn
  runtime          = var.lambda_runtime
  handler          = "handler_ask.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 30
  memory_size      = 512

  environment {
    variables = local.lambda_env
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda["ask"].name
  }

  depends_on = [aws_iam_role_policy.lambda]
}

resource "aws_lambda_function" "ops" {
  function_name    = "${local.name_prefix}-store-ops"
  role             = aws_iam_role.lambda.arn
  runtime          = var.lambda_runtime
  handler          = "handler_ops.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 25
  # ops/reconciliation_result 를 병렬로 fetch(opsstore.load_ops) — vCPU/네트워크
  # 대역폭이 메모리에 비례하므로 dashboard/ask 보다 크게 잡는다.
  memory_size = 1024

  environment {
    variables = local.ops_env
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda["ops"].name
  }

  depends_on = [aws_iam_role_policy.lambda]
}

resource "aws_lambda_function" "decision" {
  function_name    = "${local.name_prefix}-store-decision"
  role             = aws_iam_role.decision.arn
  runtime          = var.lambda_runtime
  handler          = "handler_decision.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 10
  memory_size      = 256

  environment {
    variables = local.lambda_env
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda["decision"].name
  }

  depends_on = [aws_iam_role_policy.decision]
}

resource "aws_lambda_function" "purchase_order" {
  function_name    = "${local.name_prefix}-store-purchase-order"
  role             = aws_iam_role.lambda.arn
  runtime          = var.lambda_runtime
  handler          = "handler_purchase_order.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 15
  memory_size      = 256

  dynamic "vpc_config" {
    for_each = var.vpc_id != "" ? [1] : []
    content {
      subnet_ids         = var.private_subnet_ids
      security_group_ids = [aws_security_group.dashboard_vpc[0].id]
    }
  }

  environment {
    variables = local.lambda_env
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda["purchase-order"].name
  }

  depends_on = [aws_iam_role_policy.lambda]
}

resource "aws_lambda_function" "purchase_order_receive" {
  function_name    = "${local.name_prefix}-store-purchase-order-receive"
  role             = aws_iam_role.lambda.arn
  runtime          = var.lambda_runtime
  handler          = "handler_purchase_order_receive.handler"
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  timeout          = 15
  memory_size      = 256

  dynamic "vpc_config" {
    for_each = var.vpc_id != "" ? [1] : []
    content {
      subnet_ids         = var.private_subnet_ids
      security_group_ids = [aws_security_group.dashboard_vpc[0].id]
    }
  }

  environment {
    variables = local.lambda_env
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.lambda["purchase-order-receive"].name
  }

  depends_on = [aws_iam_role_policy.lambda]
}

########################################
# API Gateway (HTTP API) — /api/dashboard, /api/ask, /api/ops/traceability
# CloudFront가 /api/* 를 prefix 그대로 전달하므로 route도 /api/ 접두어 사용
########################################

resource "aws_apigatewayv2_api" "api" {
  name          = "${local.name_prefix}-store-api"
  protocol_type = "HTTP"

  cors_configuration {
    allow_origins = ["*"]
    allow_methods = ["GET", "POST", "OPTIONS"]
    allow_headers = ["content-type", "idempotency-key"]
    max_age       = 300
  }
}

resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.api.id
  name        = "$default"
  auto_deploy = true
}

resource "aws_apigatewayv2_integration" "dashboard" {
  api_id                 = aws_apigatewayv2_api.api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.dashboard.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_integration" "ask" {
  api_id                 = aws_apigatewayv2_api.api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.ask.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_integration" "ops" {
  api_id                 = aws_apigatewayv2_api.api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.ops.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_integration" "decision" {
  api_id                 = aws_apigatewayv2_api.api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.decision.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_integration" "purchase_order" {
  api_id                 = aws_apigatewayv2_api.api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.purchase_order.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_integration" "purchase_order_receive" {
  api_id                 = aws_apigatewayv2_api.api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.purchase_order_receive.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_route" "dashboard" {
  api_id    = aws_apigatewayv2_api.api.id
  route_key = "GET /api/dashboard"
  target    = "integrations/${aws_apigatewayv2_integration.dashboard.id}"
}

resource "aws_apigatewayv2_route" "ask" {
  api_id    = aws_apigatewayv2_api.api.id
  route_key = "POST /api/ask"
  target    = "integrations/${aws_apigatewayv2_integration.ask.id}"
}

resource "aws_apigatewayv2_route" "ops" {
  api_id    = aws_apigatewayv2_api.api.id
  route_key = "GET /api/ops/traceability"
  target    = "integrations/${aws_apigatewayv2_integration.ops.id}"
}

resource "aws_apigatewayv2_route" "decision" {
  api_id    = aws_apigatewayv2_api.api.id
  route_key = "GET /api/decision"
  target    = "integrations/${aws_apigatewayv2_integration.decision.id}"
}

resource "aws_apigatewayv2_route" "purchase_order" {
  api_id    = aws_apigatewayv2_api.api.id
  route_key = "POST /api/stores/{store_id}/purchase-orders"
  target    = "integrations/${aws_apigatewayv2_integration.purchase_order.id}"
}

resource "aws_apigatewayv2_route" "purchase_order_receive" {
  api_id    = aws_apigatewayv2_api.api.id
  route_key = "POST /api/stores/{store_id}/purchase-orders/{purchase_order_id}/receive"
  target    = "integrations/${aws_apigatewayv2_integration.purchase_order_receive.id}"
}

resource "aws_lambda_permission" "dashboard" {
  statement_id  = "AllowAPIGatewayInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.dashboard.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.api.execution_arn}/*/*"
}

resource "aws_lambda_permission" "ops" {
  statement_id  = "AllowAPIGatewayInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.ops.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.api.execution_arn}/*/*"
}

resource "aws_lambda_permission" "ask" {
  statement_id  = "AllowAPIGatewayInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.ask.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.api.execution_arn}/*/*"
}

resource "aws_lambda_permission" "decision" {
  statement_id  = "AllowAPIGatewayInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.decision.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.api.execution_arn}/*/*"
}

resource "aws_lambda_permission" "purchase_order" {
  statement_id  = "AllowAPIGatewayInvokePurchaseOrder"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.purchase_order.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.api.execution_arn}/*/*"
}

resource "aws_lambda_permission" "purchase_order_receive" {
  statement_id  = "AllowAPIGatewayInvokePurchaseOrderReceive"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.purchase_order_receive.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.api.execution_arn}/*/*"
}

########################################
# CloudFront — S3 정적 사이트 + /api/* → API Gateway (동일 origin이라 CORS 불필요)
########################################

resource "aws_cloudfront_origin_access_control" "site" {
  name                              = "${local.name_prefix}-store-ui-oac"
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

resource "aws_cloudfront_distribution" "cdn" {
  enabled             = true
  is_ipv6_enabled     = true
  default_root_object = "index.html"
  price_class         = var.cloudfront_price_class
  comment             = "${local.name_prefix} store UI"

  origin {
    origin_id                = "s3-site"
    domain_name              = aws_s3_bucket.site.bucket_regional_domain_name
    origin_access_control_id = aws_cloudfront_origin_access_control.site.id
  }

  origin {
    origin_id   = "api-gw"
    domain_name = "${aws_apigatewayv2_api.api.id}.execute-api.${var.aws_region}.amazonaws.com"
    custom_origin_config {
      http_port              = 80
      https_port             = 443
      origin_protocol_policy = "https-only"
      origin_ssl_protocols   = ["TLSv1.2"]
    }
  }

  # 기본: 정적 사이트
  default_cache_behavior {
    target_origin_id       = "s3-site"
    viewer_protocol_policy = "redirect-to-https"
    allowed_methods        = ["GET", "HEAD", "OPTIONS"]
    cached_methods         = ["GET", "HEAD"]
    compress               = true
    cache_policy_id        = "658327ea-f89d-4fab-a63d-7e88639e58f6" # Managed-CachingOptimized
  }

  # /api/* → API Gateway (캐시 없음, 모든 뷰어 헤더 전달, Host 제외)
  ordered_cache_behavior {
    path_pattern             = "/api/*"
    target_origin_id         = "api-gw"
    viewer_protocol_policy   = "https-only"
    allowed_methods          = ["GET", "HEAD", "OPTIONS", "PUT", "POST", "PATCH", "DELETE"]
    cached_methods           = ["GET", "HEAD"]
    compress                 = true
    cache_policy_id          = "4135ea2d-6df8-44a3-9df3-4b5a84be39ad" # Managed-CachingDisabled
    origin_request_policy_id = "b689b0a8-53d0-40ab-baf2-68738e2966ac" # Managed-AllViewerExceptHostHeader
  }

  # SPA 라우팅: S3가 없는 경로에 403/404 → index.html 200
  custom_error_response {
    error_code            = 403
    response_code         = 200
    response_page_path    = "/index.html"
    error_caching_min_ttl = 10
  }
  custom_error_response {
    error_code            = 404
    response_code         = 200
    response_page_path    = "/index.html"
    error_caching_min_ttl = 10
  }

  restrictions {
    geo_restriction {
      restriction_type = "none"
    }
  }

  viewer_certificate {
    cloudfront_default_certificate = true
  }
}

# S3 버킷 정책: 이 CloudFront distribution의 OAC만 GetObject 허용
resource "aws_s3_bucket_policy" "site" {
  bucket = aws_s3_bucket.site.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "AllowCloudFrontOAC"
      Effect    = "Allow"
      Principal = { Service = "cloudfront.amazonaws.com" }
      Action    = "s3:GetObject"
      Resource  = "${aws_s3_bucket.site.arn}/*"
      Condition = {
        StringEquals = { "AWS:SourceArn" = aws_cloudfront_distribution.cdn.arn }
      }
    }]
  })
}
