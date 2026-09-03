"""Publish completed Historical artifacts to the official TABLEPULSE S3 layout."""

from __future__ import annotations

import argparse
import json
import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass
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
DEFAULT_CHUNK_RECORDS = 10_000


class S3UploadClient(Protocol):
    """Small boto3 S3 client boundary used by the publisher."""

    def head_object(self, *, Bucket: str, Key: str) -> Mapping[str, object]: ...

    def list_objects_v2(
        self, *, Bucket: str, Prefix: str, MaxKeys: int
    ) -> Mapping[str, object]: ...

    def upload_file(self, Filename: str, Bucket: str, Key: str) -> None: ...

    def put_object(
        self, *, Bucket: str, Key: str, Body: bytes
    ) -> Mapping[str, object]: ...


@dataclass(frozen=True)
class PublishedHistoricalRun:
    """S3 locations and counts for one completed Historical publish."""

    run_id: str
    bucket: str
    event_count: int
    events_keys: tuple[str, ...]
    snapshot_key: str
    success_key: str


def main() -> None:
    args = _parse_args()
    client = _create_s3_client(args.region)
    result = publish_historical_run(
        run_dir=args.output_dir / args.run_id,
        bucket=args.bucket,
        client=client,
        chunk_records=args.chunk_records,
    )
    print(
        f"run_id={result.run_id} events={result.event_count} "
        f"objects={len(result.events_keys)} snapshot=s3://{result.bucket}/{result.snapshot_key} "
        f"success=s3://{result.bucket}/{result.success_key}"
    )


def publish_historical_run(
    *,
    run_dir: Path,
    bucket: str,
    client: S3UploadClient,
    chunk_records: int = DEFAULT_CHUNK_RECORDS,
    now: Callable[[], datetime] | None = None,
) -> PublishedHistoricalRun:
    """Stream one completed run into partitioned Historical Bronze objects."""
    normalized_bucket = _require_non_empty(bucket, "bucket")
    if chunk_records <= 0:
        raise ValueError("chunk_records must be positive")

    run_id, events_path, snapshot_path = _validate_completed_run(run_dir)
    run_prefix = f"bronze/historical/run_id={run_id}/"
    snapshot_key = f"bootstrap-snapshots/run_id={run_id}/{SNAPSHOT_FILE_NAME}"
    success_key = f"{run_prefix}_SUCCESS"

    _refuse_existing_run(client, normalized_bucket, run_prefix, snapshot_key)

    ingested_at = _utc_timestamp((now or (lambda: datetime.now(UTC)))())
    event_count, event_keys = _upload_partitioned_events(
        events_path=events_path,
        run_id=run_id,
        ingested_at=ingested_at,
        bucket=normalized_bucket,
        client=client,
        chunk_records=chunk_records,
        temporary_directory=run_dir,
    )

    client.upload_file(
        Filename=str(snapshot_path), Bucket=normalized_bucket, Key=snapshot_key
    )
    client.put_object(Bucket=normalized_bucket, Key=success_key, Body=b"")

    return PublishedHistoricalRun(
        run_id=run_id,
        bucket=normalized_bucket,
        event_count=event_count,
        events_keys=tuple(event_keys),
        snapshot_key=snapshot_key,
        success_key=success_key,
    )


def _upload_partitioned_events(
    *,
    events_path: Path,
    run_id: str,
    ingested_at: str,
    bucket: str,
    client: S3UploadClient,
    chunk_records: int,
    temporary_directory: Path,
) -> tuple[int, list[str]]:
    """Stream JSONL and upload bounded partition chunks without materializing the run."""
    partition_sequence: dict[tuple[str, str, str, str], int] = {}
    event_count = 0
    uploaded_keys: list[str] = []

    with tempfile.TemporaryDirectory(
        dir=temporary_directory, prefix=".bronze-upload-"
    ) as temp_dir_name:
        temp_dir = Path(temp_dir_name)
        buffers: dict[tuple[str, str, str, str], tuple[Path, object, int]] = {}

        def flush(partition: tuple[str, str, str, str]) -> None:
            nonlocal buffers
            path, handle, count = buffers.pop(partition)
            handle.close()  # type: ignore[union-attr]
            if count == 0:
                path.unlink(missing_ok=True)
                return
            event_type, year, month, day = partition
            sequence = partition_sequence.get(partition, 0)
            key = (
                f"bronze/historical/run_id={run_id}/event_type={event_type}/"
                f"year={year}/month={month}/day={day}/part-{sequence:05d}.jsonl"
            )
            client.upload_file(Filename=str(path), Bucket=bucket, Key=key)
            uploaded_keys.append(key)
            partition_sequence[partition] = sequence + 1
            path.unlink(missing_ok=True)

        try:
            with events_path.open(encoding="utf-8") as events_file:
                for line_number, line in enumerate(events_file, start=1):
                    if not line.strip():
                        continue
                    event = _parse_historical_event(line, events_path, line_number)
                    _validate_event_identity(event, run_id)
                    partition = _event_partition(event, events_path, line_number)
                    event["ingested_at"] = ingested_at

                    if partition not in buffers:
                        temp_path = temp_dir / f"chunk-{len(buffers):05d}.jsonl"
                        handle = temp_path.open("w", encoding="utf-8")
                        buffers[partition] = (temp_path, handle, 0)

                    path, handle, count = buffers[partition]
                    handle.write(
                        json.dumps(event, ensure_ascii=False, separators=(",", ":"))
                    )  # type: ignore[union-attr]
                    handle.write("\n")  # type: ignore[union-attr]
                    count += 1
                    event_count += 1
                    buffers[partition] = (path, handle, count)

                    if count >= chunk_records:
                        flush(partition)

            for partition in list(buffers):
                flush(partition)
        finally:
            for path, handle, _ in buffers.values():
                try:
                    handle.close()  # type: ignore[union-attr]
                finally:
                    path.unlink(missing_ok=True)

    return event_count, uploaded_keys


def _event_partition(
    event: Mapping[str, object], events_path: Path, line_number: int
) -> tuple[str, str, str, str]:
    event_type = event.get("event_type")
    occurred_at = event.get("occurred_at")
    if not isinstance(event_type, str) or not event_type or "/" in event_type:
        raise ValueError(
            f"Historical event at line {line_number} has invalid event_type: {events_path}"
        )
    if not isinstance(occurred_at, str):
        raise ValueError(
            f"Historical event at line {line_number} has invalid occurred_at: {events_path}"
        )
    try:
        occurred = datetime.fromisoformat(occurred_at.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(
            f"Historical event at line {line_number} has invalid occurred_at: {events_path}"
        ) from error
    if occurred.tzinfo is None or occurred.utcoffset() is None:
        raise ValueError(
            f"Historical event at line {line_number} occurred_at must be timezone-aware"
        )
    return event_type, f"{occurred.year:04d}", f"{occurred.month:02d}", f"{occurred.day:02d}"


def _validate_event_identity(event: Mapping[str, object], run_id: str) -> None:
    if event.get("run_id") != run_id:
        raise ValueError("Historical events run_id does not match its run directory")
    if event.get("source") != HISTORICAL_GENERATOR_SOURCE:
        raise ValueError("Historical events source must be 'historical-generator'")


def _refuse_existing_run(
    client: S3UploadClient, bucket: str, run_prefix: str, snapshot_key: str
) -> None:
    response = client.list_objects_v2(Bucket=bucket, Prefix=run_prefix, MaxKeys=1)
    if int(response.get("KeyCount", 0) or 0) > 0 or response.get("Contents"):
        raise FileExistsError(f"Historical run is already published: {run_prefix}")
    if _object_exists(client, bucket, snapshot_key):
        raise FileExistsError(f"Historical snapshot is already published: {snapshot_key}")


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
        raise FileNotFoundError(f"Historical snapshot file does not exist: {snapshot_path}")

    snapshot = HistoricalOperationalSnapshot.load(snapshot_path)
    if snapshot.run_id != run_id:
        raise ValueError(
            "Historical snapshot run_id does not match its run directory: "
            f"snapshot={snapshot.run_id!r}, directory={run_id!r}"
        )
    return run_id, events_path, snapshot_path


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
    parser.add_argument("--chunk-records", type=int, default=DEFAULT_CHUNK_RECORDS)
    return parser.parse_args()


def _require_non_empty(value: str, name: str) -> str:
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{name} must not be empty")
    return normalized


if __name__ == "__main__":
    main()
