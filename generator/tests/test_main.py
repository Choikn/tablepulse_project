from uuid import UUID

import pytest

from app.config import Settings
from app.main import _create_run_id, main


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
