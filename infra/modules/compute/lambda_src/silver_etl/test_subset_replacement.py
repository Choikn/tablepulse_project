"""Unit tests for the one-table Historical subset transaction primitive."""

from __future__ import annotations

import sys
import unittest

sys.path.insert(0, "/var/task")

from pyiceberg.exceptions import CommitFailedException
from subset_replacement import publish_subset


class _Snapshot:
    def __init__(self, snapshot_id: int) -> None:
        self.snapshot_id = snapshot_id


class _Transaction:
    def __init__(self, table, should_fail: bool = False) -> None:
        self.table = table
        self.should_fail = should_fail
        self.operations: list[tuple[str, object]] = []

    def delete(self, **kwargs):
        self.operations.append(("delete", kwargs["delete_filter"]))

    def add_files(self, **kwargs):
        self.operations.append(("add_files", tuple(kwargs["file_paths"])))

    def commit_transaction(self):
        self.table.transactions.append(self.operations)
        if self.should_fail:
            raise CommitFailedException("stale table metadata")
        self.table.snapshot_id += 1
        return self.table


class _Table:
    def __init__(self, snapshot_id: int, fail: bool = False) -> None:
        self.snapshot_id = snapshot_id
        self.fail = fail
        self.transactions: list[list[tuple[str, object]]] = []

    def current_snapshot(self):
        return _Snapshot(self.snapshot_id)

    def transaction(self):
        return _Transaction(self, self.fail)


class SubsetReplacementTests(unittest.TestCase):
    def test_delete_and_add_are_staged_in_one_transaction(self) -> None:
        table = _Table(10)
        result = publish_subset(
            lambda: table,
            replace_historical_run_id="old-run",
            candidate_file_paths=["s3://lake/candidate.parquet"],
            snapshot_properties={"test": "true"},
        )

        self.assertEqual(result.before_snapshot_id, 10)
        self.assertEqual(result.after_snapshot_id, 11)
        self.assertEqual([name for name, _ in table.transactions[0]], ["delete", "add_files"])

    def test_empty_candidate_is_a_delete_only_atomic_transaction(self) -> None:
        table = _Table(10)
        publish_subset(
            lambda: table,
            replace_historical_run_id="old-run",
            candidate_file_paths=[],
            snapshot_properties={},
        )
        self.assertEqual([name for name, _ in table.transactions[0]], ["delete"])

    def test_conflict_reloads_and_reuses_candidate_files(self) -> None:
        stale = _Table(10, fail=True)
        fresh = _Table(20)
        calls = 0

        def load_table():
            nonlocal calls
            calls += 1
            return stale if calls == 1 else fresh

        result = publish_subset(
            load_table,
            replace_historical_run_id="old-run",
            candidate_file_paths=["s3://lake/candidate.parquet"],
            snapshot_properties={},
            max_retries=1,
            retry_wait_seconds=0,
        )
        self.assertEqual(result.attempts, 2)
        self.assertEqual(result.before_snapshot_id, 20)
        self.assertEqual(result.after_snapshot_id, 21)
        self.assertEqual(stale.transactions[0][1][1], fresh.transactions[0][1][1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
