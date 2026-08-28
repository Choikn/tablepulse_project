"""Apply D7-A migrations then bootstrap PostgreSQL from Master Seed + Snapshot."""

from __future__ import annotations

import os
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from alembic.config import Config

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def main() -> None:
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))
    from backend.app.db import DatabaseSettings, create_session_factory
    from backend.app.master_data import load_master_data
    from backend.app.postgres_bootstrap import bootstrap_postgres_from_snapshot
    from backend.app.snapshot import load_historical_snapshot

    database = DatabaseSettings.from_env()
    _migrate(database.database_url)
    master_data = load_master_data(
        Path(
            os.getenv(
                "MASTER_DATA_DIR", str(PROJECT_ROOT / "generator/seeds/restaurant")
            )
        )
    )
    snapshot = load_historical_snapshot(
        Path(os.getenv("SNAPSHOT_PATH", str(PROJECT_ROOT / "snapshot.json")))
    )
    timezone = ZoneInfo(os.getenv("TIMEZONE", "Asia/Seoul"))
    session_factory = create_session_factory(database.database_url)
    with session_factory() as session:
        result = bootstrap_postgres_from_snapshot(
            session,
            master_data,
            snapshot,
            lambda: datetime.now(timezone),
        )
    action = "applied" if result.applied else "already initialized"
    print(f"PostgreSQL snapshot bootstrap {action}: {result.snapshot_run_id}")


def _migrate(database_url: str) -> None:
    from alembic import command

    config = Config(str(PROJECT_ROOT / "backend" / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", database_url)
    command.upgrade(config, "head")


if __name__ == "__main__":
    main()
