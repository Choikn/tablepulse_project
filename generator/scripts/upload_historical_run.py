"""Publish completed Historical artifacts to S3 without regenerating events."""

from __future__ import annotations

import argparse
import json
import tempfile
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

import boto3
from botocore.exceptions import ClientError
from restaurant_contract.event import HISTORICAL_GENERATOR_SOURCE

from app.domains.restaurant.snapshot import HistoricalOperationalSnapshot
from scripts.run_historical import DEFAULT_OUTPUT_DIR

EVENTS_FILE_NAME = "events.jsonl"
SNAPSHOT_FILE_NAME = "snapshot.json"


class S3UploadClient(Protocol):
    """Small boto3 S3 client boundary used by the publisher."""

    def head_object(self, *, Bucket: str, Key: str) -> Mapping[str, object]: ...

    def upload_file(self, Filename: str, Bucket: str, Key: str) -> None: ...

    def put_object(
        self, *, Bucket: str, Key: str, Body: bytes
    ) -> Mapping[str, object]: ...


def main() -> None:
    args = _parse_args()
    client = _create_s3_client(args.region)
    result = publish_historical_run(
        run_dir=args.output_dir / args.run_id,
        bucket=args.bucket,
        client=client,
    )
    print(
        f"run_id={result.run_id} events=s3://{result.bucket}/{result.events_key} "
        f"snapshot=s3://{result.bucket}/{result.snapshot_key} "
        f"success=s3://{result.bucket}/{result.success_key}"
    )


class PublishedHistoricalRun:
    """S3 locations for one completed Historical publish."""

    def __init__(
        self,
        run_id: str,
        bucket: str,
        events_key: str,
        snapshot_key: str,
        success_key: str,
    ) -> None:
        self.run_id = run_id
        self.bucket = bucket
        self.events_key = events_key
        self.snapshot_key = snapshot_key
        self.success_key = success_key


def publish_historical_run(
    *,
    run_dir: Path,
    bucket: str,
    client: S3UploadClient,
    now: Callable[[], datetime] | None = None,
) -> PublishedHistoricalRun:
    """Publish a completed run with one ingestion timestamp for all its Events."""
    normalized_bucket = _require_non_empty(bucket, "bucket")
    run_id, events_path, snapshot_path = _validate_completed_run(run_dir)
    keys = _historical_keys(run_id)

    if _object_exists(client, normalized_bucket, keys.success):
        msg = f"Historical run is already published: {run_id}"
        raise FileExistsError(msg)

    ingested_at = _utc_timestamp((now or (lambda: datetime.now(UTC)))())
    bronze_events_path = _write_bronze_events(
        events_path, run_id, ingested_at, temporary_directory=run_dir
    )
    try:
        client.upload_file(
            Filename=str(bronze_events_path),
            Bucket=normalized_bucket,
            Key=keys.events,
        )
        client.upload_file(
            Filename=str(snapshot_path),
            Bucket=normalized_bucket,
            Key=keys.snapshot,
        )
        client.put_object(Bucket=normalized_bucket, Key=keys.success, Body=b"")
    finally:
        bronze_events_path.unlink(missing_ok=True)

    return PublishedHistoricalRun(
        run_id,
        normalized_bucket,
        keys.events,
        keys.snapshot,
        keys.success,
    )


class _HistoricalKeys:
    def __init__(self, events: str, snapshot: str, success: str) -> None:
        self.events = events
        self.snapshot = snapshot
        self.success = success


def _historical_keys(run_id: str) -> _HistoricalKeys:
    """Keep Historical events, bootstrap state, and completion separate."""
    return _HistoricalKeys(
        events=f"bronze/historical/{run_id}/{EVENTS_FILE_NAME}",
        snapshot=f"bootstrap/historical/{run_id}/{SNAPSHOT_FILE_NAME}",
        success=f"historical/{run_id}/_SUCCESS",
    )


def _validate_completed_run(run_dir: Path) -> tuple[str, Path, Path]:
    if not run_dir.is_dir():
        raise FileNotFoundError(f"Historical run directory does not exist: {run_dir}")
    run_id = run_dir.name
    if run_id.startswith(".") or run_id.endswith(".incomplete"):
        raise ValueError(f"cannot publish incomplete Historical run: {run_dir}")

    events_path = run_dir / EVENTS_FILE_NAME
    snapshot_path = run_dir / SNAPSHOT_FILE_NAME
    if not events_path.is_file():
        raise FileNotFoundError(f"Historical events file does not exist: {events_path}")
    if not snapshot_path.is_file():
        raise FileNotFoundError(
            f"Historical snapshot file does not exist: {snapshot_path}"
        )

    snapshot = HistoricalOperationalSnapshot.load(snapshot_path)
    if snapshot.run_id != run_id:
        msg = (
            "Historical snapshot run_id does not match its run directory: "
            f"snapshot={snapshot.run_id!r}, directory={run_id!r}"
        )
        raise ValueError(msg)
    return run_id, events_path, snapshot_path


def _write_bronze_events(
    events_path: Path,
    run_id: str,
    ingested_at: str,
    *,
    temporary_directory: Path,
) -> Path:
    """Transform JSONL one line at a time without changing the local artifact."""
    transformed_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=temporary_directory,
            prefix=".bronze-",
            suffix=".jsonl",
            delete=False,
        ) as transformed:
            transformed_path = Path(transformed.name)
            with events_path.open(encoding="utf-8") as events_file:
                for line_number, line in enumerate(events_file, start=1):
                    if not line.strip():
                        continue
                    event = _parse_historical_event(line, events_path, line_number)
                    if event.get("run_id") != run_id:
                        raise ValueError(
                            "Historical events run_id does not match its run directory"
                        )
                    if event.get("source") != HISTORICAL_GENERATOR_SOURCE:
                        raise ValueError(
                            "Historical events source must be 'historical-generator'"
                        )
                    event["ingested_at"] = ingested_at
                    transformed.write(
                        json.dumps(event, ensure_ascii=False, separators=(",", ":"))
                    )
                    transformed.write("\n")
    except Exception:
        if transformed_path is not None:
            transformed_path.unlink(missing_ok=True)
        raise
    assert transformed_path is not None
    return transformed_path


def _parse_historical_event(
    line: str, events_path: Path, line_number: int
) -> dict[str, object]:
    try:
        parsed = json.loads(line)
    except json.JSONDecodeError as error:
        raise ValueError(
            f"Historical events file has invalid JSONL record at line {line_number}: "
            f"{events_path}"
        ) from error
    if not isinstance(parsed, dict):
        raise ValueError(
            f"Historical events JSONL record at line {line_number} must be an object"
        )
    return parsed


def _utc_timestamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("ingested_at clock must return a timezone-aware datetime")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _object_exists(client: S3UploadClient, bucket: str, key: str) -> bool:
    try:
        client.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        error_code = str(error.response.get("Error", {}).get("Code", ""))
        if error_code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise
    return True


def _create_s3_client(region: str | None) -> S3UploadClient:
    if region is None:
        return boto3.client("s3")
    return boto3.client("s3", region_name=region)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--region")
    return parser.parse_args()


def _require_non_empty(value: str, name: str) -> str:
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{name} must not be empty")
    return normalized


if __name__ == "__main__":
    main()
