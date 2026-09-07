"""Lambda 환경변수 → 설정. Terraform이 채운다."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    store_id: str
    realtime_table: str
    lake_bucket: str
    reference_key: str
    bedrock_region: str
    bedrock_model: str
    guardrail_id: str
    guardrail_version: str
    analytics_enabled: bool
    athena_workgroup: str
    athena_output: str
    glue_database: str
    decision_api_base_url: str
    decision_api_timeout_seconds: float

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Config:
        e = env if env is not None else dict(os.environ)
        return cls(
            store_id=e.get("STORE_ID", "STORE-001"),
            realtime_table=e["REALTIME_TABLE_NAME"],
            lake_bucket=e["LAKE_BUCKET"],
            reference_key=e.get("REFERENCE_KEY", "reference/serving/master.json"),
            bedrock_region=e.get("BEDROCK_REGION", "ca-central-1"),
            bedrock_model=e.get(
                "BEDROCK_MODEL", "anthropic.claude-3-haiku-20240307-v1:0"
            ),
            guardrail_id=e.get("BEDROCK_GUARDRAIL_ID", ""),
            guardrail_version=e.get("BEDROCK_GUARDRAIL_VERSION", "DRAFT"),
            analytics_enabled=e.get("ANALYTICS_ENABLED", "false").lower() == "true",
            athena_workgroup=e.get("ATHENA_WORKGROUP", ""),
            athena_output=e.get("ATHENA_OUTPUT_URI", ""),
            glue_database=e.get("GLUE_DATABASE", ""),
            decision_api_base_url=e.get("DECISION_API_BASE_URL", "").rstrip("/"),
            decision_api_timeout_seconds=float(
                e.get("DECISION_API_TIMEOUT_SECONDS", "10")
            ),
        )
