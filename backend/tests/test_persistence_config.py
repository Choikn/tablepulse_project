"""Persistence-backend selection tests."""

from __future__ import annotations

import pytest
from backend.app.main import BackendSettings, PersistenceBackend


def test_file_is_the_default_persistence_backend(monkeypatch) -> None:
    monkeypatch.delenv("PERSISTENCE_BACKEND", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)

    settings = BackendSettings.from_env()

    assert settings.persistence_backend is PersistenceBackend.FILE
    assert settings.database_url is None


def test_postgres_requires_database_url(monkeypatch) -> None:
    monkeypatch.setenv("PERSISTENCE_BACKEND", "postgres")
    monkeypatch.delenv("DATABASE_URL", raising=False)

    with pytest.raises(ValueError, match="DATABASE_URL"):
        BackendSettings.from_env()


def test_postgres_settings_accept_database_url(monkeypatch) -> None:
    monkeypatch.setenv("PERSISTENCE_BACKEND", "postgres")
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://localhost/restaurant")

    settings = BackendSettings.from_env()

    assert settings.persistence_backend is PersistenceBackend.POSTGRES
    assert settings.database_url == "postgresql+psycopg://localhost/restaurant"
