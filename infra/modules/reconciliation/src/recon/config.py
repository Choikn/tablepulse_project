"""Lambda 환경변수 → 설정. Terraform이 채운다."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    lake_bucket: str
    glue_database: str
    bronze_table: str
    athena_workgroup: str
    athena_output: str
    recon_table: str
    settlement_stream: str
    state_machine_arn: str
    target_lag_minutes: int
    targeted_lookback_days: int

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Config:
        e = env if env is not None else dict(os.environ)
        return cls(
            lake_bucket=e["LAKE_BUCKET"],
            glue_database=e["GLUE_DATABASE"],
            bronze_table=e.get("BRONZE_TABLE", "bronze_events"),
            athena_workgroup=e["ATHENA_WORKGROUP"],
            athena_output=e["ATHENA_OUTPUT_URI"],
            recon_table=e["RECON_TABLE_NAME"],
            settlement_stream=e.get("SETTLEMENT_STREAM_NAME", ""),
            state_machine_arn=e.get("STATE_MACHINE_ARN", ""),
            target_lag_minutes=int(e.get("RECON_TARGET_LAG_MINUTES", "20")),
            targeted_lookback_days=int(e.get("TARGETED_LOOKBACK_DAYS", "3")),
        )
