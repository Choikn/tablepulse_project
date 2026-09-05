"""Streaming candidate artifacts and manifest helpers for Historical rebuilds.

Candidate Parquet is written below the owning Silver table's ``data/rebuild``
prefix.  Before publication those files are not referenced by Iceberg.  After
``Transaction.add_files`` succeeds they are normal, durable Iceberg data files
and must not be removed.
"""

from __future__ import annotations

import json
import os
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import boto3
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

_S3 = boto3.client("s3")
_REGION = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")


def manifest_key(processing_run_id: str) -> str:
    return f"system/batch-artifacts/silver-rebuild/{processing_run_id}/manifest.json"


def read_manifest(bucket: str, processing_run_id: str) -> dict:
    key = manifest_key(processing_run_id)
    return json.loads(_S3.get_object(Bucket=bucket, Key=key)["Body"].read())


def write_manifest(bucket: str, manifest: Mapping) -> None:
    processing_run_id = manifest["processing_run_id"]
    _S3.put_object(
        Bucket=bucket,
        Key=manifest_key(processing_run_id),
        Body=json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8"),
        ContentType="application/json",
    )


def utc_now_text() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


@dataclass(slots=True)
class CandidateWriter:
    """Bounded in-memory Parquet writer partitioned by ``occurred_at`` day."""

    bucket: str
    processing_run_id: str
    schemas: Mapping[str, pa.Schema]
    row_group_size: int = 512
    max_open_buffers: int = 16
    _buffers: OrderedDict[tuple[str, str], list[dict]] = field(default_factory=OrderedDict)
    _files: dict[str, list[str]] = field(default_factory=dict)
    _part_number: int = 0
    _filesystem: pafs.S3FileSystem = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self._filesystem = pafs.S3FileSystem(region=_REGION)
        self._files = {name: [] for name in self.schemas}

    def append(self, table_name: str, row: dict) -> None:
        occurred_at = row["occurred_at"]
        day = occurred_at.astimezone(UTC).date().isoformat()
        key = (table_name, day)
        buffer = self._buffers.get(key)
        if buffer is None:
            while len(self._buffers) >= self.max_open_buffers:
                oldest_key = next(iter(self._buffers))
                self._flush(oldest_key)
            buffer = []
            self._buffers[key] = buffer
        else:
            self._buffers.move_to_end(key)
        buffer.append(row)
        if len(buffer) >= self.row_group_size:
            self._buffers.pop(key)
            self._flush(key, buffer)

    def close(self) -> dict[str, list[str]]:
        for key, rows in list(self._buffers.items()):
            self._buffers.pop(key)
            self._flush(key, rows)
        return self._files

    def _flush(self, key: tuple[str, str], rows: list[dict] | None = None) -> None:
        table_name, day = key
        if rows is None:
            rows = self._buffers.pop(key, [])
        if not rows:
            return
        self._part_number += 1
        path = (
            f"s3://{self.bucket}/silver/{table_name}/data/rebuild/"
            f"{self.processing_run_id}/occurred_date={day}/"
            f"part-{self._part_number:08d}-{uuid4().hex}.parquet"
        )
        arrow_table = pa.Table.from_pylist(rows, schema=self.schemas[table_name])
        with self._filesystem.open_output_stream(path.removeprefix("s3://")) as sink:
            pq.write_table(arrow_table, sink)
        self._files[table_name].append(path)


def delete_candidate_files(candidate_files: Mapping[str, list[str]]) -> None:
    """Best-effort cleanup for candidate files that never reached Iceberg."""
    filesystem = pafs.S3FileSystem(region=_REGION)
    for paths in candidate_files.values():
        for path in paths:
            try:
                filesystem.delete_file(path.removeprefix("s3://"))
            except Exception:  # noqa: BLE001,S110 - cleanup must not mask a root failure
                pass


def iter_candidate_rows(paths: list[str]):
    """Yield candidate rows in Parquet batches without loading a Fact at once."""
    filesystem = pafs.S3FileSystem(region=_REGION)
    for path in paths:
        parquet = pq.ParquetFile(path.removeprefix("s3://"), filesystem=filesystem)
        for batch in parquet.iter_batches(batch_size=1024):
            yield from pa.Table.from_batches([batch]).to_pylist()


def unique_key(value: tuple[object, ...]) -> str:
    """Stable SQLite-safe representation for a Fact business key."""
    return json.dumps(value, default=str, separators=(",", ":"))


def temp_validation_path(processing_run_id: str) -> Path:
    return Path("/tmp") / f"tablepulse-silver-rebuild-{processing_run_id}.sqlite3"
