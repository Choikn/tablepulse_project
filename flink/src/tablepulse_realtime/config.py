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
    # events source의 Kinesis record publisher: "POLLING"(classic GetRecords) 또는
    # "EFO"(Enhanced Fan-Out / SubscribeToShard). 1-shard events 스트림을
    # Firehose(polling)와 공유하면 shard당 GetRecords 5회/초 한도를 두고 경합해
    # Firehose가 Kinesis.Throttling을 겪는다. EFO는 전용 push 파이프라 그 폴링
    # 예산을 안 쓴다. EFO 컨슈머는 Terraform(infra/modules/realtime)이 미리
    # 등록하고 여기에 이름/ARN으로 주입된다 — job은 registration=NONE으로 붙기만
    # 하고 스스로 register/deregister 하지 않는다.
    events_record_publisher: str = "POLLING"
    events_efo_consumer_name: str = ""
    events_efo_consumer_arn: str = ""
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


def kinesis_consumer_properties(
    *,
    region: str,
    stream_name: str,
    initial_position: str,
    record_publisher: str = "POLLING",
    efo_consumer_name: str = "",
    efo_consumer_arn: str = "",
) -> dict[str, str]:
    """FlinkKinesisConsumer 프로퍼티 맵을 만든다.

    POLLING은 기존 classic GetRecords 동작 그대로. EFO는 source를
    SubscribeToShard로 바꾸되, Terraform이 이미 등록해 둔 컨슈머에
    ``registration=NONE`` 으로 붙는다 — job은 이름 + ARN만 넘기고
    RegisterStreamConsumer/DeregisterStreamConsumer를 호출하지 않는다.
    """
    props = {
        "aws.region": region,
        "flink.stream.initpos": initial_position,
        # shard iterator가 오래돼도 실패 대신 커넥터가 복구하도록
        "flink.shard.getrecords.maxretries": "3",
    }
    publisher = record_publisher.strip().upper()
    if publisher == "EFO":
        if not efo_consumer_name or not efo_consumer_arn:
            raise ValueError(
                "EFO record publisher는 efo_consumer_name과 efo_consumer_arn이 "
                "모두 필요하다 (Terraform이 미리 등록한 컨슈머)"
            )
        props["flink.stream.recordpublisher"] = "EFO"
        props["flink.stream.efo.consumername"] = efo_consumer_name
        props["flink.stream.efo.registration"] = "NONE"
        props[f"flink.stream.efo.consumerarn.{stream_name}"] = efo_consumer_arn
    elif publisher != "POLLING":
        raise ValueError(f"지원하지 않는 record publisher: {record_publisher!r}")
    return props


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
