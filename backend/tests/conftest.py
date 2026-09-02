from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from alembic.config import Config
from backend.app.db import create_database_engine, create_session_factory
from backend.app.main import BackendSettings
from sqlalchemy import text
from sqlalchemy.engine import make_url

from alembic import command

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def postgres_session_factory():
    """Provide an isolated, intentionally named PostgreSQL test database."""
    database_url = os.getenv("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("TEST_DATABASE_URL is not configured")
    if make_url(database_url).database != "generator_d7a_test":
        pytest.skip("TEST_DATABASE_URL must target the generator_d7a_test database")

    engine = create_database_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text("DROP SCHEMA public CASCADE"))
        connection.execute(text("CREATE SCHEMA public"))
    config = Config(str(PROJECT_ROOT / "backend" / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", database_url)
    command.upgrade(config, "head")
    yield create_session_factory(database_url)
    engine.dispose()


@pytest.fixture
def snapshot_path(tmp_path: Path) -> Path:
    path = tmp_path / "snapshot.json"
    path.write_text(
        json.dumps(
            {
                "snapshot_schema_version": "1.1",
                "snapshot_at": "2026-08-27T00:00:00+09:00",
                "run_id": "historical-run-001",
                "inventory": [
                    {
                        "store_id": "STORE-001",
                        "ingredient_id": "ING-001",
                        "quantity": "12345.5",
                        "unit": "g",
                        "version": 0,
                    },
                    {
                        "store_id": "STORE-001",
                        "ingredient_id": "ING-002",
                        "quantity": "1000",
                        "unit": "g",
                        "version": 0,
                    },
                    {
                        "store_id": "STORE-001",
                        "ingredient_id": "ING-003",
                        "quantity": "1000",
                        "unit": "g",
                        "version": 0,
                    },
                    {
                        "store_id": "STORE-001",
                        "ingredient_id": "ING-004",
                        "quantity": "1000",
                        "unit": "g",
                        "version": 0,
                    },
                ],
                "pending_purchase_orders": [
                    {
                        "purchase_order_id": "PO-001",
                        "store_id": "STORE-001",
                        "supplier_id": "SUP-001",
                        "ingredient_id": "ING-001",
                        "ordered_quantity": "5000",
                        "unit": "g",
                        "ordered_at": "2026-08-26T10:00:00+09:00",
                        "expected_at": "2026-08-29T10:00:00+09:00",
                        "run_id": "historical-run-001",
                        "version": 1,
                    },
                    {
                        "purchase_order_id": "PO-OTHER-STORE",
                        "store_id": "STORE-002",
                        "supplier_id": "SUP-001",
                        "ingredient_id": "ING-001",
                        "ordered_quantity": "2000",
                        "unit": "g",
                        "ordered_at": "2026-08-25T10:00:00+09:00",
                        "expected_at": "2026-08-28T10:00:00+09:00",
                        "run_id": "historical-run-001",
                        "version": 1,
                    },
                ],
                "inventory_policies": [
                    {
                        "store_id": "STORE-001",
                        "ingredient_id": "ING-001",
                        "reorder_point": "10000",
                        "target_quantity": "50000",
                    }
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return path


@pytest.fixture
def settings(tmp_path: Path, snapshot_path: Path) -> BackendSettings:
    root = Path(__file__).resolve().parents[2]
    return BackendSettings(
        root / "generator" / "seeds" / "restaurant",
        snapshot_path,
        tmp_path / "runtime" / "runtime_state.json",
        ZoneInfo("Asia/Seoul"),
        "backend-test",
    )


@pytest.fixture
def fixed_now() -> datetime:
    return datetime(2026, 8, 27, 9, tzinfo=ZoneInfo("Asia/Seoul"))
