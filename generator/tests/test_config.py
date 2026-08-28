from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.config import Settings, SimulationMode


def test_settings_loads_historical_values() -> None:
    settings = Settings.from_env(
        {
            "MODE": "historical",
            "TIMEZONE": "Asia/Seoul",
            "START_AT": "2026-01-01T00:00:00+09:00",
            "END_AT": "2026-01-02T00:00:00+09:00",
            "SEED": "42",
        }
    )

    assert settings.mode is SimulationMode.HISTORICAL
    assert settings.timezone == ZoneInfo("Asia/Seoul")
    assert settings.start_at == datetime.fromisoformat("2026-01-01T00:00:00+09:00")
    assert settings.end_at == datetime.fromisoformat("2026-01-02T00:00:00+09:00")
    assert settings.seed == 42


def test_historical_mode_requires_time_range() -> None:
    with pytest.raises(ValueError, match="START_AT and END_AT"):
        Settings.from_env({"MODE": "historical"})


@pytest.mark.parametrize("name", ["START_AT", "END_AT"])
def test_settings_rejects_naive_datetime(name: str) -> None:
    values = {
        "MODE": "historical",
        "START_AT": "2026-01-01T00:00:00+09:00",
        "END_AT": "2026-01-02T00:00:00+09:00",
    }
    values[name] = "2026-01-01T00:00:00"

    with pytest.raises(ValueError, match=f"{name} must include timezone"):
        Settings.from_env(values)


def test_settings_rejects_invalid_mode() -> None:
    with pytest.raises(ValueError, match="MODE must be either"):
        Settings.from_env({"MODE": "batch"})


def test_settings_loads_realtime_output_options() -> None:
    settings = Settings.from_env(
        {
            "MODE": "realtime",
            "TIME_SCALE": "10",
            "SERIALIZER": "json",
            "WRITERS": "stdout,file,kinesis",
            "LOG_FILE": "/tmp/events.jsonl",
            "AWS_REGION": "ap-northeast-2",
            "KINESIS_STREAM_NAME": "restaurant-events",
        }
    )

    assert settings.time_scale == 10.0
    assert settings.writers == ("stdout", "file", "kinesis")
    assert str(settings.log_file) == "/tmp/events.jsonl"


def test_settings_accepts_avro_serializer() -> None:
    assert Settings.from_env({"SERIALIZER": "avro"}).serializer == "avro"


def test_settings_loads_corruption_options() -> None:
    settings = Settings.from_env(
        {
            "CORRUPTION_RATE": "0.25",
            "CORRUPTION_TYPES": "wrong_type,duplicate",
            "INCLUDE_CORRUPTION_LABEL": "true",
        }
    )

    assert settings.corruption_rate == 0.25
    assert settings.corruption_types == ("wrong_type", "duplicate")
    assert settings.include_corruption_label is True


def test_settings_loads_optional_run_id() -> None:
    assert Settings.from_env({"RUN_ID": "demo-20260827-001"}).run_id == (
        "demo-20260827-001"
    )


@pytest.mark.parametrize("value", ["-0.1", "1.1", "invalid"])
def test_settings_rejects_invalid_corruption_rate(value: str) -> None:
    with pytest.raises(ValueError, match="CORRUPTION_RATE must be between 0 and 1"):
        Settings.from_env({"CORRUPTION_RATE": value})


def test_settings_rejects_unknown_corruption_type() -> None:
    with pytest.raises(ValueError, match="unsupported CORRUPTION_TYPES"):
        Settings.from_env({"CORRUPTION_TYPES": "unknown"})


def test_settings_rejects_json_only_corruption_for_avro() -> None:
    with pytest.raises(ValueError, match="not supported for avro"):
        Settings.from_env({"SERIALIZER": "avro", "CORRUPTION_TYPES": "wrong_type"})


@pytest.mark.parametrize("value", ["0", "-1", "invalid"])
def test_settings_rejects_invalid_time_scale(value: str) -> None:
    with pytest.raises(ValueError, match="TIME_SCALE must be a positive number"):
        Settings.from_env({"TIME_SCALE": value})


def test_settings_requires_writer_specific_configuration() -> None:
    with pytest.raises(ValueError, match="LOG_FILE"):
        Settings.from_env({"WRITERS": "file"})
    with pytest.raises(ValueError, match="AWS_REGION and KINESIS_STREAM_NAME"):
        Settings.from_env({"WRITERS": "kinesis"})


def test_settings_rejects_unsupported_scenario() -> None:
    with pytest.raises(ValueError, match="SCENARIO must be one of"):
        Settings.from_env({"SCENARIO": "unknown"})


def test_settings_accepts_temporary_closure_scenario() -> None:
    assert Settings.from_env({"SCENARIO": "temporary_closure"}).scenario == (
        "temporary_closure"
    )
