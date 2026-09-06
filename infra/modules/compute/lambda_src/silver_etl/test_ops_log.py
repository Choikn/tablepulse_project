"""Unit tests for the ops_processing_run append-only log writer (TRE-32)."""

from __future__ import annotations

import json
import sys
import unittest

sys.path.insert(0, "/var/task")

import ops_log


class _RecordingS3:
    def __init__(self) -> None:
        self.put_calls: list[dict] = []

    def put_object(self, **kwargs) -> dict:
        self.put_calls.append(kwargs)
        return {}


class _BoomS3:
    def put_object(self, **kwargs) -> dict:
        raise RuntimeError("S3 is down")


class OpsLogTests(unittest.TestCase):
    def setUp(self) -> None:
        self.original_s3 = ops_log._S3

    def tearDown(self) -> None:
        ops_log._S3 = self.original_s3

    def test_key_is_partitioned_by_write_date_and_unique_per_attempt(self) -> None:
        fake_s3 = _RecordingS3()
        ops_log._S3 = fake_s3

        ops_log.log_processing_run_event(
            "my-bucket",
            processing_run_id="run-1",
            phase="daily",
            status="SUCCEEDED",
            started_at="2026-09-06T05:00:00.000000Z",
            request_id="req-1",
            input_mode="realtime_date",
            target_date="2026-09-06",
            counts={"read_counts": {"order_created": 2}},
        )

        self.assertEqual(len(fake_s3.put_calls), 1)
        call = fake_s3.put_calls[0]
        self.assertEqual(call["Bucket"], "my-bucket")
        self.assertEqual(
            call["Key"],
            "ops/processing_run/run_date=2026-09-06/run-1-daily-req-1.jsonl",
        )

        row = json.loads(call["Body"].decode("utf-8").strip())
        self.assertEqual(row["processing_run_id"], "run-1")
        self.assertEqual(row["phase"], "daily")
        self.assertEqual(row["status"], "SUCCEEDED")
        self.assertEqual(row["request_id"], "req-1")
        # counts is stored as a JSON-encoded string (see ops_log.py) since
        # daily-batch and rebuild-phase result shapes don't share a schema.
        counts = json.loads(row["counts"])
        self.assertEqual(counts["read_counts"], {"order_created": 2})
        self.assertIsNotNone(row["finished_at"])

    def test_retry_of_same_processing_run_id_gets_a_distinct_object(self) -> None:
        # A retried Lambda invocation reuses the same processing_run_id/phase
        # but gets a fresh aws_request_id - the key must include request_id
        # so the earlier (failed) attempt's row is never overwritten. This is
        # an audit log, not an upsert table like the Silver Fact tables.
        fake_s3 = _RecordingS3()
        ops_log._S3 = fake_s3

        for request_id in ("attempt-1", "attempt-2"):
            ops_log.log_processing_run_event(
                "my-bucket",
                processing_run_id="run-retry",
                phase="daily",
                status="FAILED",
                started_at="2026-09-06T05:00:00Z",
                request_id=request_id,
                error="boom",
            )

        keys = {call["Key"] for call in fake_s3.put_calls}
        self.assertEqual(len(keys), 2)

    def test_write_failure_is_swallowed_not_raised(self) -> None:
        # Observability must never break the pipeline it is observing: if S3
        # itself is down, log_processing_run_event must not propagate that.
        ops_log._S3 = _BoomS3()

        try:
            ops_log.log_processing_run_event(
                "my-bucket",
                processing_run_id="run-2",
                phase="daily",
                status="FAILED",
                started_at="2026-09-06T05:00:00Z",
                request_id="req-2",
                error="boom",
            )
        except Exception as exc:  # pragma: no cover - the assertion below is the real check
            self.fail(f"log_processing_run_event must never raise, but raised {exc!r}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
