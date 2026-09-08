variable "project_name" {
  description = "프로젝트 이름 (리소스 이름 접두어)"
  type        = string
  default     = "tablepulse"
}

variable "environment" {
  description = "배포 환경"
  type        = string
  default     = "dev"
}

variable "aws_region" {
  description = "이 스택이 배포되는 리전 (IAM ARN / Lambda env 구성)"
  type        = string
}

variable "store_id" {
  description = "이 서빙이 담당하는 매장 (매장 1개). DynamoDB PK = STORE#<store_id>"
  type        = string
  default     = "STORE-001"
}

# --- 상위 스택이 remote state로 주입 -------------------------------------------

variable "realtime_table_name" {
  description = "Flink realtime projection이 있는 DynamoDB 테이블 이름"
  type        = string
}

variable "realtime_table_arn" {
  description = "realtime DynamoDB 테이블 ARN"
  type        = string
}

variable "lake_bucket_name" {
  description = "Data Lake S3 버킷 (reference/serving/ 읽기, athena 결과 쓰기)"
  type        = string
}

variable "lake_bucket_arn" {
  description = "Data Lake S3 버킷 ARN"
  type        = string
}

variable "glue_database_name" {
  description = "분석(analytics) 경로용 Glue Catalog DB (application-batch 소유). 없으면 analytics 경로만 비활성"
  type        = string
  default     = ""
}

variable "athena_workgroup_name" {
  description = "analytics 쿼리 실행 Athena WorkGroup"
  type        = string
  default     = ""
}

variable "athena_workgroup_arn" {
  description = "Athena WorkGroup ARN (IAM 대상)"
  type        = string
  default     = ""
}

variable "athena_query_results_uri" {
  description = "Athena 결과 위치 s3://.../system/athena-query-results/"
  type        = string
  default     = ""
}

# --- 튜너블 ------------------------------------------------------------------

variable "reference_s3_key" {
  description = "매장 마스터데이터(재료명/메뉴명/리드타임/config) JSON의 S3 key. 사용자가 직접 업로드"
  type        = string
  default     = "reference/serving/master.json"
}

variable "bedrock_region" {
  description = "Bedrock 호출 리전. 계정이 ca-central-1로 제한(SCP)돼 있으면 그대로 두고 direct 모델 사용"
  type        = string
  default     = "ca-central-1"
}

variable "bedrock_model" {
  description = <<-EOT
    invoke_model에 넘길 모델 식별자.
    - direct(권장): "anthropic.claude-3-haiku-20240307-v1:0" — ca-central-1 네이티브, profile 불필요
    - cross-region: "us.anthropic.claude-3-5-haiku-20241022-v1:0" (bedrock_use_inference_profile=true 필요)
  EOT
  type        = string
  default     = "anthropic.claude-3-haiku-20240307-v1:0"
}

variable "bedrock_use_inference_profile" {
  description = "bedrock_model이 cross-region inference profile일 때 true. IAM에 라우팅 리전 foundation-model ARN을 추가한다"
  type        = bool
  default     = false
}

variable "bedrock_profile_route_regions" {
  description = "inference profile이 라우팅하는 리전들 (use_inference_profile=true일 때만)"
  type        = list(string)
  default     = ["us-east-1", "us-east-2", "us-west-2"]
}

variable "bedrock_guardrail_id" {
  description = "(선택) Bedrock Guardrail identifier. 지정 시 ask Lambda가 모든 InvokeModel에 적용"
  type        = string
  default     = ""
}

variable "bedrock_guardrail_version" {
  description = "(선택) Bedrock Guardrail version (예: DRAFT 또는 1)"
  type        = string
  default     = "DRAFT"
}

# --- Ops Traceability (Admin 뷰) ------------------------------------------

variable "events_stream_name" {
  description = "restaurant events Kinesis 스트림 이름 (컴포넌트 상태 메트릭용)"
  type        = string
  default     = ""
}

variable "firehose_stream_name" {
  description = "Bronze Firehose delivery stream name (component delivery metrics)"
  type        = string
  default     = ""
}

variable "settlement_stream_name" {
  description = "Inventory settlement Kinesis stream name (component metrics)"
  type        = string
  default     = ""
}

variable "flink_application_name" {
  description = "Managed Flink 애플리케이션 이름 (millisBehindLatest 등 메트릭용)"
  type        = string
  default     = ""
}

variable "decision_api_base_url" {
  description = "Base URL for the internal backend Decision API"
  type        = string
  default     = ""
}

variable "decision_api_timeout_seconds" {
  type    = number
  default = 35
}

variable "vpc_id" {
  type    = string
  default = ""
}

variable "private_subnet_ids" {
  type    = list(string)
  default = []
}

variable "backend_alb_security_group_id" {
  type    = string
  default = ""
}

variable "ops_lookback_days" {
  description = "ops/ 감사 JSONL을 며칠치 로드할지"
  type        = number
  default     = 2
}

variable "ops_api_key" {
  description = "설정 시 /api/ops/traceability 요청 헤더 x-api-key 와 일치해야 함 (빈값=인증 없음)"
  type        = string
  default     = ""
  sensitive   = true
}

variable "lambda_runtime" {
  description = "Lambda Python 런타임 (boto3 제공)"
  type        = string
  default     = "python3.12"
}

variable "log_retention_days" {
  description = "CloudWatch 로그 보존 기간(일)"
  type        = number
  default     = 14
}

variable "cloudfront_price_class" {
  description = "CloudFront price class"
  type        = string
  default     = "PriceClass_100"
}
