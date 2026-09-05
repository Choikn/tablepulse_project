"""Apply D7-A migrations then bootstrap PostgreSQL from Master Seed + Snapshot."""

from __future__ import annotations

import os
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from alembic.config import Config

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SNAPSHOT_PATH = PROJECT_ROOT / "snapshot.json"
BOOTSTRAP_SNAPSHOT_PATH = Path("/tmp/tablepulse-bootstrap/snapshot.json")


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
    snapshot_path, is_downloaded = _resolve_snapshot_path()
    try:
        snapshot = load_historical_snapshot(snapshot_path)
        timezone = ZoneInfo(os.getenv("TIMEZONE", "Asia/Seoul"))
        session_factory = create_session_factory(database.database_url)
        with session_factory() as session:
            result = bootstrap_postgres_from_snapshot(
                session,
                master_data,
                snapshot,
                lambda: datetime.now(timezone),
            )
    finally:
        if is_downloaded:
            snapshot_path.unlink(missing_ok=True)
    action = "applied" if result.applied else "already initialized"
    print(f"PostgreSQL snapshot bootstrap {action}: {result.snapshot_run_id}")


def _migrate(database_url: str) -> None:
    from alembic import command

    config = Config(str(PROJECT_ROOT / "backend" / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", database_url)
    command.upgrade(config, "head")


def _resolve_snapshot_path() -> tuple[Path, bool]:
    """Use S3 only for the AWS bootstrap boundary; preserve local paths."""
    snapshot_s3_uri = os.getenv("SNAPSHOT_S3_URI")
    if not snapshot_s3_uri:
        return Path(os.getenv("SNAPSHOT_PATH", str(DEFAULT_SNAPSHOT_PATH))), False

    bucket, key = _parse_s3_uri(snapshot_s3_uri)
    BOOTSTRAP_SNAPSHOT_PATH.parent.mkdir(parents=True, exist_ok=True)
    _download_s3_object(bucket, key, BOOTSTRAP_SNAPSHOT_PATH)
    return BOOTSTRAP_SNAPSHOT_PATH, True


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    if not uri.startswith("s3://"):
        raise ValueError("SNAPSHOT_S3_URI must use the s3://bucket/key format")
    location = uri.removeprefix("s3://")
    bucket, separator, key = location.partition("/")
    if not bucket or not separator or not key:
        raise ValueError("SNAPSHOT_S3_URI must include both bucket and object key")
    return bucket, key


def _download_s3_object(bucket: str, key: str, destination: Path) -> None:
    import boto3

    boto3.client("s3").download_file(bucket, key, str(destination))


if __name__ == "__main__":
    main()
