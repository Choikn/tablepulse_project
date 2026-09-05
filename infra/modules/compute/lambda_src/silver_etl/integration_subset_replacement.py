"""Live Glue/S3 integration tests for Historical subset replacement.

This is deliberately opt-in because it creates then removes disposable
Iceberg tables under the development lake. Run it inside the Silver ETL image:

  TABLEPULSE_RUN_AWS_INTEGRATION=1 python integration_subset_replacement.py
"""

from __future__ import annotations

import os
import sys
import uuid
from datetime import datetime, timezone

sys.path.insert(0, "/var/task")

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import NestedField, StringType, TimestamptzType
from subset_replacement import historical_subset_filter, publish_subset

DATABASE = os.environ.get("GLUE_DATABASE_NAME", "tablepulse_dev_lake")
BUCKET = os.environ.get("LAKE_BUCKET_NAME", "tablepulse-lake")
REGION = os.environ.get("AWS_DEFAULT_REGION", "ca-central-1")
NOW = datetime(2026, 9, 5, 0, 0, tzinfo=timezone.utc)


def _arrow_table(rows: list[dict]) -> pa.Table:
    return pa.Table.from_pylist(
        rows,
        schema=pa.schema(
            [
                pa.field("id", pa.string(), nullable=False),
                pa.field("source", pa.string(), nullable=False),
                pa.field("run_id", pa.string(), nullable=False),
                pa.field("occurred_at", pa.timestamp("us", tz="UTC"), nullable=False),
            ]
        ),
    )


def _schema() -> Schema:
    return Schema(
        NestedField(1, "id", StringType(), required=True),
        NestedField(2, "source", StringType(), required=True),
        NestedField(3, "run_id", StringType(), required=True),
        NestedField(4, "occurred_at", TimestamptzType(), required=True),
    )


def _spec() -> PartitionSpec:
    return PartitionSpec(
        PartitionField(source_id=4, field_id=1000, transform=DayTransform(), name="occurred_date")
    )


def _initial_rows() -> list[dict]:
    return [
        {"id": "backend-a", "source": "backend", "run_id": "backend-run", "occurred_at": NOW},
        {"id": "backend-b", "source": "backend", "run_id": "backend-run", "occurred_at": NOW},
        {"id": "historical-h1", "source": "historical-generator", "run_id": "old-run", "occurred_at": NOW},
        {"id": "historical-h2", "source": "historical-generator", "run_id": "old-run", "occurred_at": NOW},
    ]


def _write_candidate(location: str, suffix: str, rows: list[dict]) -> str:
    path = f"{location}data/rebuild/{suffix}/part-00000.parquet"
    filesystem = pafs.S3FileSystem(region=REGION)
    with filesystem.open_output_stream(path.removeprefix("s3://")) as sink:
        pq.write_table(_arrow_table(rows), sink)
    return path


def _ids(catalog, identifier: str) -> set[str]:
    return {row["id"] for row in catalog.load_table(identifier).scan().to_arrow().to_pylist()}


def _new_table(catalog, suffix: str):
    table_name = f"it_subset_replace_{suffix}"
    identifier = f"{DATABASE}.{table_name}"
    location = f"s3://{BUCKET}/system/integration-tests/{table_name}/"
    table = catalog.create_table(
        identifier,
        schema=_schema(),
        location=location,
        partition_spec=_spec(),
        properties={"commit.retry.num-retries": "0"},
    )
    table.append(_arrow_table(_initial_rows()))
    return identifier, location


def _cleanup(catalog, identifier: str) -> None:
    try:
        catalog.drop_table(identifier)
    except Exception:  # noqa: BLE001,S110 - test cleanup must not hide assertion failures
        pass


def _test_mixed_subset_replacement(catalog, suffix: str) -> None:
    identifier, location = _new_table(catalog, f"mixed_{suffix}")
    try:
        candidate_path = _write_candidate(
            location,
            f"mixed_{suffix}",
            [
                {"id": "historical-h3", "source": "historical-generator", "run_id": "old-run", "occurred_at": NOW},
                {"id": "historical-h4", "source": "historical-generator", "run_id": "old-run", "occurred_at": NOW},
            ],
        )
        result = publish_subset(
            lambda: catalog.load_table(identifier),
            replace_historical_run_id="old-run",
            candidate_file_paths=[candidate_path],
            snapshot_properties={"tablepulse.integration": "mixed-subset"},
            max_retries=0,
        )
        assert _ids(catalog, identifier) == {"backend-a", "backend-b", "historical-h3", "historical-h4"}
        assert result.before_snapshot_id != result.after_snapshot_id
        print("PASS mixed subset replacement", flush=True)
    finally:
        _cleanup(catalog, identifier)


def _test_backend_append_survives(catalog, suffix: str) -> None:
    identifier, location = _new_table(catalog, f"backend_{suffix}")
    try:
        candidate_path = _write_candidate(
            location,
            f"backend_{suffix}",
            [
                {"id": "historical-h3", "source": "historical-generator", "run_id": "old-run", "occurred_at": NOW},
                {"id": "historical-h4", "source": "historical-generator", "run_id": "old-run", "occurred_at": NOW},
            ],
        )
        stale_table = catalog.load_table(identifier)
        stale_transaction = stale_table.transaction()
        stale_transaction.delete(delete_filter=historical_subset_filter("old-run"))
        stale_transaction.add_files(file_paths=[candidate_path])

        catalog.load_table(identifier).append(
            _arrow_table(
                [{"id": "backend-c", "source": "backend", "run_id": "backend-run", "occurred_at": NOW}]
            )
        )
        try:
            stale_transaction.commit_transaction()
        except (CommitFailedException, ValidationException):
            # Discard the stale transaction. The helper reloads metadata and
            # reuses the same immutable candidate file.
            publish_subset(
                lambda: catalog.load_table(identifier),
                replace_historical_run_id="old-run",
                candidate_file_paths=[candidate_path],
                snapshot_properties={"tablepulse.integration": "backend-retry"},
                max_retries=1,
            )
        assert _ids(catalog, identifier) == {
            "backend-a",
            "backend-b",
            "backend-c",
            "historical-h3",
            "historical-h4",
        }
        print("PASS concurrent backend append preservation", flush=True)
    finally:
        _cleanup(catalog, identifier)


def _test_conflict_then_fresh_retry(catalog, suffix: str) -> None:
    identifier, location = _new_table(catalog, f"conflict_{suffix}")
    try:
        first_candidate = _write_candidate(
            location,
            f"first_{suffix}",
            [{"id": "historical-h3", "source": "historical-generator", "run_id": "old-run", "occurred_at": NOW}],
        )
        second_candidate = _write_candidate(
            location,
            f"second_{suffix}",
            [{"id": "historical-h4", "source": "historical-generator", "run_id": "old-run", "occurred_at": NOW}],
        )
        stale_table = catalog.load_table(identifier)
        stale_transaction = stale_table.transaction()
        stale_transaction.delete(delete_filter=historical_subset_filter("old-run"))
        stale_transaction.add_files(file_paths=[first_candidate])

        publish_subset(
            lambda: catalog.load_table(identifier),
            replace_historical_run_id="old-run",
            candidate_file_paths=[second_candidate],
            snapshot_properties={"tablepulse.integration": "competing-historical"},
            max_retries=0,
        )

        conflict_seen = False
        try:
            stale_transaction.commit_transaction()
        except (CommitFailedException, ValidationException):
            conflict_seen = True
        assert conflict_seen, "stale overlapping Historical replacement must conflict"

        publish_subset(
            lambda: catalog.load_table(identifier),
            replace_historical_run_id="old-run",
            candidate_file_paths=[first_candidate],
            snapshot_properties={"tablepulse.integration": "fresh-retry"},
            max_retries=1,
        )
        assert _ids(catalog, identifier) == {"backend-a", "backend-b", "historical-h3"}
        print("PASS stale conflict then fresh retry", flush=True)
    finally:
        _cleanup(catalog, identifier)


def _test_snapshot_rollback(catalog, suffix: str) -> None:
    identifier, location = _new_table(catalog, f"rollback_{suffix}")
    try:
        candidate_path = _write_candidate(
            location,
            f"rollback_{suffix}",
            [{"id": "historical-h3", "source": "historical-generator", "run_id": "old-run", "occurred_at": NOW}],
        )
        result = publish_subset(
            lambda: catalog.load_table(identifier),
            replace_historical_run_id="old-run",
            candidate_file_paths=[candidate_path],
            snapshot_properties={"tablepulse.integration": "rollback"},
            max_retries=0,
        )
        catalog.load_table(identifier).manage_snapshots().rollback_to_snapshot(
            result.before_snapshot_id
        ).commit()
        assert _ids(catalog, identifier) == {
            "backend-a",
            "backend-b",
            "historical-h1",
            "historical-h2",
        }
        print("PASS snapshot rollback", flush=True)
    finally:
        _cleanup(catalog, identifier)


def main() -> None:
    if os.environ.get("TABLEPULSE_RUN_AWS_INTEGRATION") != "1":
        raise SystemExit("set TABLEPULSE_RUN_AWS_INTEGRATION=1 to run this live test")

    catalog = load_catalog("glue", type="glue")
    suffix = uuid.uuid4().hex[:10]
    requested = os.environ.get("TABLEPULSE_INTEGRATION_TEST", "all")
    tests = {
        "mixed": _test_mixed_subset_replacement,
        "backend": _test_backend_append_survives,
        "conflict": _test_conflict_then_fresh_retry,
        "rollback": _test_snapshot_rollback,
    }
    if requested == "all":
        selected = tests.values()
    elif requested in tests:
        selected = (tests[requested],)
    else:
        raise SystemExit(f"unknown TABLEPULSE_INTEGRATION_TEST: {requested}")
    for test in selected:
        test(catalog, suffix)
    print("all subset replacement integration tests passed", flush=True)


if __name__ == "__main__":
    main()
