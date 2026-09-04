"""실시간 job용 Kinesis source 빌더.

PyFlink를 임포트하므로 이 모듈은 Managed Flink 런타임 안에서, 또는 ``flink`` extra를
설치한 로컬 실행에서만 로드된다. 이 source가 공급하는 dataflow 로직은 오퍼레이터
클래스에 있고, 그건 클러스터 없이 테스트된다.
"""

from __future__ import annotations

from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import DataStream, StreamExecutionEnvironment
from pyflink.datastream.connectors.kinesis import FlinkKinesisConsumer

from tablepulse_realtime.config import Config


def _consumer_properties(config: Config, initial_position: str) -> dict[str, str]:
    return {
        "aws.region": config.region,
        "flink.stream.initpos": initial_position,
        # shard iterator가 오래돼도 실패 대신 커넥터가 복구하도록
        "flink.shard.getrecords.maxretries": "3",
    }


def events_stream(
    env: StreamExecutionEnvironment, config: Config
) -> DataStream:
    consumer = FlinkKinesisConsumer(
        config.events_stream_name,
        SimpleStringSchema(),
        _consumer_properties(config, config.events_stream_initial_position),
    )
    return env.add_source(consumer, source_name="restaurant-events")


def settlement_stream(
    env: StreamExecutionEnvironment, config: Config
) -> DataStream:
    consumer = FlinkKinesisConsumer(
        config.settlement_stream_name,
        SimpleStringSchema(),
        _consumer_properties(config, config.settlement_stream_initial_position),
    )
    return env.add_source(consumer, source_name="settlement-events")
