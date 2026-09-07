"""Tests for the backend-package ops_processing_run writer.

Mirrors infra/modules/compute/lambda_src/silver_etl/test_ops_log.py -- the
two ``ops_log`` modules must stay behaviourally identical (same S3 key
layout, same row schema) even though they live in different Lambda
packaging trees. See backend/app/ops_log.py's module docstring for why the
module is duplicated instead of shared.
"""

from __future__ import annotations

import json

from backend.app import ops_log


class _RecordingS3:
    def __init__(self) -> None:
        self.put_calls: list[dict] = []

    def put_object(self, **kwargs):
        self.put_calls.append(kwargs)
        return {}


class _BoomS3:
    def put_object(self, **kwargs):
        raise RuntimeError("S3 is down")


def test_key_is_partitioned_by_write_date_and_unique_per_attempt(monkeypatch) -> None:
    fake_s3 = _RecordingS3()
    monkeypatch.setattr(ops_log, "_S3", fake_s3)

    ops_log.log_processing_run_event(
        "tablepulse-lake",
        processing_run_id="tre31-periodic-req-1",
        phase="gold",
        status="SUCCEEDED",
        started_at="2026-09-06T05:13:11.123456Z",
        request_id="req-1",
        target_date="2026-09-06",
        counts={"status": "COMPLETE"},
    )

    assert len(fake_s3.put_calls) == 1
    call = fake_s3.put_calls[0]
    assert call["Bucket"] == "tablepulse-lake"
    assert call["Key"] == (
        "ops/processing_run/run_date=2026-09-06/"
        "tre31-periodic-req-1-gold-req-1.jsonl"
    )
    row = json.loads(call["Body"].decode("utf-8"))
    assert row["processing_run_id"] == "tre31-periodic-req-1"
    assert row["phase"] == "gold"
    assert row["status"] == "SUCCEEDED"
    assert row["target_date"] == "2026-09-06"
    assert json.loads(row["counts"]) == {"status": "COMPLETE"}


def test_retry_of_same_processing_run_id_gets_a_distinct_object(monkeypatch) -> None:
    fake_s3 = _RecordingS3()
    monkeypatch.setattr(ops_log, "_S3", fake_s3)

    for request_id in ("req-1", "req-2"):
        ops_log.log_processing_run_event(
            "tablepulse-lake",
            processing_run_id="tre31-periodic-same-run",
            phase="gold",
            status="FAILED",
            started_at="2026-09-06T05:13:11.123456Z",
            request_id=request_id,
            error="boom",
        )

    keys = {call["Key"] for call in fake_s3.put_calls}
    assert len(keys) == 2


def test_write_failure_is_swallowed_not_raised(monkeypatch) -> None:
    monkeypatch.setattr(ops_log, "_S3", _BoomS3())

    ops_log.log_processing_run_event(
        "tablepulse-lake",
        processing_run_id="tre31-periodic-req-1",
        phase="gold",
        status="SUCCEEDED",
        started_at="2026-09-06T05:13:11.123456Z",
        request_id="req-1",
    )
    # No exception means the observability write failure was swallowed.
