"""실시간 job의 런타임 설정.

Managed Service for Apache Flink에서는 값이 application property group(JSON 파일로
전달)에서 온다. 로컬에서는 환경 변수, 그다음 아래 기본값으로 fallback한다.
여기 있는 건 전부 tunable이며 contract가 아니다.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, fields
from pathlib import Path

PROPERTY_GROUP = "tablepulse.realtime"
_RUNTIME_PROPERTIES_ENV = "KINESIS_ANALYTICS_JAVA_PROPERTIES_FILE"
_DEFAULT_RUNTIME_PROPERTIES = "/etc/flink/application_properties.json"


@dataclass(frozen=True)  # slots=False: frozen+slots dataclass는 py3.11에서 pickle 이슈
class Config:
    region: str = "ca-central-1"
    events_stream_name: str = "tablepulse-restaurant-events"
    events_stream_initial_position: str = "LATEST"
    settlement_stream_name: str = "tablepulse-settlement-events"
    settlement_stream_initial_position: str = "TRIM_HORIZON"
    table_name: str = "tablepulse-realtime"
    store_timezone: str = "Asia/Seoul"
    sequence_gap_grace_ms: int = 120_000
    # B2 미확정 — reconciliation_window row TTL
    recon_window_ttl_seconds: int = 7 * 24 * 3600
    checkpoint_interval_ms: int = 60_000
    parallelism: int = 1

    @classmethod
    def from_mapping(cls, values: dict[str, object]) -> Config:
        kwargs: dict[str, object] = {}
        for spec in fields(cls):
            if spec.name not in values:
                continue
            raw = values[spec.name]
            kwargs[spec.name] = (
                int(raw) if isinstance(spec.default, int) else str(raw)
            )
        return cls(**kwargs)  # type: ignore[arg-type]

    @classmethod
    def from_runtime(cls) -> Config:
        values: dict[str, object] = {}
        values.update(_load_property_group())
        for spec in fields(cls):
            env = os.environ.get(f"TABLEPULSE_{spec.name.upper()}")
            if env is not None:
                values[spec.name] = env
        return cls.from_mapping(values)


def _load_property_group() -> dict[str, object]:
    path = Path(
        os.environ.get(_RUNTIME_PROPERTIES_ENV, _DEFAULT_RUNTIME_PROPERTIES)
    )
    if not path.is_file():
        return {}
    try:
        groups = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    for group in groups:
        if group.get("PropertyGroupId") == PROPERTY_GROUP:
            return dict(group.get("PropertyMap", {}))
    return {}
