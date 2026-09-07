"""``config.kinesis_consumer_properties`` 프로퍼티 매핑 + Config round-trip 테스트."""

from __future__ import annotations

import pytest

from tablepulse_realtime.config import Config, kinesis_consumer_properties

_EFO_ARN = (
    "arn:aws:kinesis:ca-central-1:111122223333:stream/"
    "tablepulse-restaurant-events/consumer/tablepulse-realtime-efo:1700000000"
)


def test_polling_is_the_default_publisher():
    props = kinesis_consumer_properties(
        region="ca-central-1",
        stream_name="tablepulse-restaurant-events",
        initial_position="LATEST",
    )
    assert props == {
        "aws.region": "ca-central-1",
        "flink.stream.initpos": "LATEST",
        "flink.shard.getrecords.maxretries": "3",
    }
    assert not any(key.startswith("flink.stream.efo") for key in props)
    assert "flink.stream.recordpublisher" not in props


def test_efo_publisher_attaches_to_preregistered_consumer():
    props = kinesis_consumer_properties(
        region="ca-central-1",
        stream_name="tablepulse-restaurant-events",
        initial_position="LATEST",
        record_publisher="EFO",
        efo_consumer_name="tablepulse-realtime-efo",
        efo_consumer_arn=_EFO_ARN,
    )
    assert props["flink.stream.recordpublisher"] == "EFO"
    assert props["flink.stream.efo.consumername"] == "tablepulse-realtime-efo"
    # 컨슈머는 Terraform이 이미 등록했으므로 job은 붙기만 한다.
    assert props["flink.stream.efo.registration"] == "NONE"
    assert (
        props["flink.stream.efo.consumerarn.tablepulse-restaurant-events"]
        == _EFO_ARN
    )
    # polling 기본값은 EFO에서도 그대로 유지된다.
    assert props["flink.stream.initpos"] == "LATEST"
    assert props["flink.shard.getrecords.maxretries"] == "3"


def test_efo_consumerarn_key_follows_the_stream_name():
    props = kinesis_consumer_properties(
        region="ca-central-1",
        stream_name="tablepulse-settlement-events",
        initial_position="TRIM_HORIZON",
        record_publisher="efo",  # 대소문자 무관
        efo_consumer_name="c",
        efo_consumer_arn="arn:aws:kinesis:...:consumer/c:1",
    )
    assert "flink.stream.efo.consumerarn.tablepulse-settlement-events" in props


def test_efo_requires_both_name_and_arn():
    with pytest.raises(ValueError):
        kinesis_consumer_properties(
            region="ca-central-1",
            stream_name="s",
            initial_position="LATEST",
            record_publisher="EFO",
            efo_consumer_name="only-name",
        )
    with pytest.raises(ValueError):
        kinesis_consumer_properties(
            region="ca-central-1",
            stream_name="s",
            initial_position="LATEST",
            record_publisher="EFO",
            efo_consumer_arn="only-arn",
        )


def test_unknown_publisher_is_rejected():
    with pytest.raises(ValueError):
        kinesis_consumer_properties(
            region="ca-central-1",
            stream_name="s",
            initial_position="LATEST",
            record_publisher="SUBSCRIBE",
        )


def test_config_round_trips_efo_fields_from_property_map():
    config = Config.from_mapping(
        {
            "events_record_publisher": "EFO",
            "events_efo_consumer_name": "tablepulse-realtime-efo",
            "events_efo_consumer_arn": _EFO_ARN,
        }
    )
    assert config.events_record_publisher == "EFO"
    assert config.events_efo_consumer_name == "tablepulse-realtime-efo"
    assert config.events_efo_consumer_arn == _EFO_ARN


def test_config_default_is_polling_with_no_efo_identifiers():
    config = Config()
    assert config.events_record_publisher == "POLLING"
    assert config.events_efo_consumer_name == ""
    assert config.events_efo_consumer_arn == ""
