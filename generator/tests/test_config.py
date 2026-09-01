from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.config import Settings, SimulationMode
from app.domains.restaurant.scenarios import ScenarioName


def test_settings_loads_historical_compatibility_values() -> None:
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


def test_settings_loads_realtime_backend_options() -> None:
    settings = Settings.from_env(
        {
            "BACKEND_URL": "http://backend:8000/",
            "REQUEST_TIMEOUT": "2.5",
            "TIME_SCALE": "10",
            "RUN_ID": "traffic-001",
        }
    )

    assert settings.backend_url == "http://backend:8000"
    assert settings.request_timeout == 2.5
    assert settings.time_scale == 10
    assert settings.run_id == "traffic-001"


@pytest.mark.parametrize("name", ["TIME_SCALE", "REQUEST_TIMEOUT"])
@pytest.mark.parametrize("value", ["0", "-1", "invalid"])
def test_settings_rejects_non_positive_numbers(name: str, value: str) -> None:
    with pytest.raises(ValueError, match=f"{name} must be a positive number"):
        Settings.from_env({name: value})


def test_settings_rejects_invalid_backend_url() -> None:
    with pytest.raises(ValueError, match="BACKEND_URL"):
        Settings.from_env({"BACKEND_URL": "backend:8000"})


def test_settings_rejects_unsupported_scenario() -> None:
    with pytest.raises(ValueError, match="SCENARIO must be one of"):
        Settings.from_env({"SCENARIO": "unknown"})


@pytest.mark.parametrize("scenario", list(ScenarioName))
def test_settings_accepts_every_restaurant_scenario(scenario: ScenarioName) -> None:
    assert Settings.from_env({"SCENARIO": scenario.value}).scenario == scenario.value


def test_settings_normalizes_scenario_case() -> None:
    assert Settings.from_env({"SCENARIO": "DEMAND_SPIKE"}).scenario == "demand_spike"
