from datetime import datetime
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest

from app.config import Settings
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.main import _create_realtime_producer, _create_run_id, main


def test_explicit_run_id_is_preserved() -> None:
    assert _create_run_id(Settings.from_env({"RUN_ID": "replay-001"})) == "replay-001"


def test_default_run_id_is_unique_per_execution(monkeypatch) -> None:
    monkeypatch.setattr("app.main.uuid4", lambda: UUID(int=42))

    assert _create_run_id(Settings.from_env({"MODE": "realtime"})) == (
        "realtime-00000000-0000-0000-0000-00000000002a"
    )


def test_main_explains_historical_mode_requires_a_dedicated_runner(
    monkeypatch,
) -> None:
    settings = Settings.from_env(
        {
            "MODE": "historical",
            "START_AT": "2026-01-01T00:00:00+09:00",
            "END_AT": "2026-01-02T00:00:00+09:00",
        }
    )
    monkeypatch.setattr("app.main.Settings.from_env", staticmethod(lambda: settings))

    with pytest.raises(ValueError, match="dedicated Historical runner"):
        main()


def test_realtime_setup_loads_backend_master_data_and_excludes_closure_scenario(
    monkeypatch,
) -> None:
    master_data = load_restaurant_master_data()
    monkeypatch.setattr(
        "app.main.HttpBackendClient.restaurant_master_data",
        lambda _client: master_data,
    )
    producer = _create_realtime_producer(
        Settings.from_env({"SCENARIO": "temporary_closure", "SEED": "42"}),
        "realtime-test",
    )

    # The closure is a Historical operational scenario, not a Realtime demand input.
    closure_time = datetime(2026, 8, 29, 12, tzinfo=ZoneInfo("Asia/Seoul"))
    assert producer._traffic_by_store["STORE-001"].rate_at(closure_time) > 0
