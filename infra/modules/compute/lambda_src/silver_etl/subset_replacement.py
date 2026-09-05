"""Iceberg Historical-subset replacement primitives.

This module intentionally has no TABLEPULSE business mapping.  It only
replaces the already-validated rows identified by the existing Event lineage:
``source=historical-generator AND run_id=<run_id>``.

The caller must build candidate Parquet before calling :func:`publish_subset`.
No current Fact table is changed while candidate build or validation runs.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from time import sleep

from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import And, EqualTo

HISTORICAL_SOURCE = "historical-generator"


@dataclass(frozen=True, slots=True)
class SubsetPublishResult:
    """Snapshot lineage produced by one Fact-table subset replacement."""

    before_snapshot_id: int | None
    after_snapshot_id: int | None
    attempts: int


def historical_subset_filter(replace_historical_run_id: str):
    """Return the existing-lineage predicate for one Historical Fact subset."""
    return And(
        EqualTo("source", HISTORICAL_SOURCE),
        EqualTo("run_id", replace_historical_run_id),
    )


def publish_subset(
    load_table: Callable[[], object],
    *,
    replace_historical_run_id: str,
    candidate_file_paths: Sequence[str],
    snapshot_properties: dict[str, str],
    max_retries: int = 2,
    retry_wait_seconds: float = 0.25,
) -> SubsetPublishResult:
    """Atomically replace one Historical subset in one Iceberg Fact table.

    ``delete`` and ``add_files`` are staged on the same PyIceberg table
    transaction.  A failed catalog commit leaves the table's current snapshot
    unchanged.  On an optimistic concurrency failure the old transaction is
    discarded, the caller's ``load_table`` function obtains fresh metadata,
    and the same immutable candidate Parquet files are used for the retry.

    Candidate files become normal Iceberg data files after a successful commit;
    callers must not delete them after success.
    """
    if not replace_historical_run_id:
        raise ValueError("replace_historical_run_id is required")
    if max_retries < 0:
        raise ValueError("max_retries must be non-negative")

    predicate = historical_subset_filter(replace_historical_run_id)
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 2):
        table = load_table()
        current_snapshot = table.current_snapshot()
        before_snapshot_id = current_snapshot.snapshot_id if current_snapshot else None
        try:
            transaction = table.transaction()
            transaction.delete(
                delete_filter=predicate,
                snapshot_properties=snapshot_properties,
            )
            if candidate_file_paths:
                transaction.add_files(
                    file_paths=list(candidate_file_paths),
                    snapshot_properties=snapshot_properties,
                    check_duplicate_files=True,
                )
            committed_table = transaction.commit_transaction()
            after_snapshot = committed_table.current_snapshot()
            return SubsetPublishResult(
                before_snapshot_id=before_snapshot_id,
                after_snapshot_id=after_snapshot.snapshot_id if after_snapshot else None,
                attempts=attempt,
            )
        except (CommitFailedException, ValidationException) as exc:
            last_error = exc
            if attempt > max_retries:
                break
            if retry_wait_seconds:
                sleep(retry_wait_seconds)

    assert last_error is not None
    raise last_error
