"""실시간 job용 Kinesis source 빌더.

PyFlink를 임포트하므로 이 모듈은 Managed Flink 런타임 안에서, 또는 ``flink`` extra를
설치한 로컬 실행에서만 로드된다. 이 source가 공급하는 dataflow 로직은 오퍼레이터
클래스에 있고, 그건 클러스터 없이 테스트된다. 프로퍼티 맵을 만드는 순수 로직은
``config.kinesis_consumer_properties`` 에 있고 ``tests/test_config.py`` 가 검증한다.
"""

from __future__ import annotations

from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import DataStream, StreamExecutionEnvironment
from pyflink.datastream.connectors.kinesis import FlinkKinesisConsumer

from tablepulse_realtime.config import Config, kinesis_consumer_properties


def events_stream(
    env: StreamExecutionEnvironment, config: Config
) -> DataStream:
    # events 스트림만 EFO — Firehose와 shard를 공유하는 유일한 소비자라
    # polling budget 경합(Kinesis.Throttling)을 여기서만 없애면 된다.
    consumer = FlinkKinesisConsumer(
        config.events_stream_name,
        SimpleStringSchema(),
        kinesis_consumer_properties(
            region=config.region,
            stream_name=config.events_stream_name,
            initial_position=config.events_stream_initial_position,
            record_publisher=config.events_record_publisher,
            efo_consumer_name=config.events_efo_consumer_name,
            efo_consumer_arn=config.events_efo_consumer_arn,
        ),
    )
    return env.add_source(consumer, source_name="restaurant-events")


def settlement_stream(
    env: StreamExecutionEnvironment, config: Config
) -> DataStream:
    # settlement은 저빈도 단독 컨슈머라 EFO 비용을 들일 이유가 없다 — polling 유지.
    consumer = FlinkKinesisConsumer(
        config.settlement_stream_name,
        SimpleStringSchema(),
        kinesis_consumer_properties(
            region=config.region,
            stream_name=config.settlement_stream_name,
            initial_position=config.settlement_stream_initial_position,
        ),
    )
    return env.add_source(consumer, source_name="settlement-events")
