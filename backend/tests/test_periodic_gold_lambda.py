from __future__ import annotations

from types import SimpleNamespace

import pytest
from backend.app import periodic_gold_lambda


class _S3:
    pass


def test_handler_delegates_to_shared_runner(monkeypatch) -> None:
    monkeypatch.setenv("GLUE_DATABASE_NAME", "tablepulse_dev_lake")
    monkeypatch.setenv("ATHENA_WORKGROUP_NAME", "tablepulse-dev-batch")
    monkeypatch.setenv("LAKE_BUCKET_NAME", "tablepulse-lake")
    monkeypatch.setattr(periodic_gold_lambda.boto3, "client", lambda *a, **k: _S3())
    monkeypatch.setattr(
        periodic_gold_lambda,
        "_resolve_latest_reference_snapshot",
        lambda s3, bucket: "reference-1",
    )
    captured = {}

    def fake_run(**kwargs):
        captured.update(kwargs)
        return {"status": "COMPLETE"}

    monkeypatch.setattr(periodic_gold_lambda, "run_periodic_gold", fake_run)
    result = periodic_gold_lambda.handler(
        {"target_date": "2026-09-06", "history_window_days": 84},
        SimpleNamespace(aws_request_id="request-123"),
    )

    assert captured["as_of"].isoformat() == "2026-09-07T00:00:00+09:00"
    assert captured["reference_snapshot_id"] == "reference-1"
    assert captured["processing_run_id"] == "tre31-periodic-request-123"
    assert result["status"] == "COMPLETE"


@pytest.mark.parametrize("event", [{}, {"target_date": "invalid"}])
def test_handler_rejects_invalid_input(monkeypatch, event) -> None:
    monkeypatch.setenv("GLUE_DATABASE_NAME", "db")
    monkeypatch.setenv("ATHENA_WORKGROUP_NAME", "wg")
    monkeypatch.setenv("LAKE_BUCKET_NAME", "bucket")
    with pytest.raises(ValueError):
        periodic_gold_lambda.handler(event, SimpleNamespace(aws_request_id="id"))


def test_handler_propagates_runner_failure(monkeypatch) -> None:
    monkeypatch.setenv("GLUE_DATABASE_NAME", "db")
    monkeypatch.setenv("ATHENA_WORKGROUP_NAME", "wg")
    monkeypatch.setenv("LAKE_BUCKET_NAME", "bucket")
    monkeypatch.setattr(periodic_gold_lambda.boto3, "client", lambda *a, **k: _S3())
    monkeypatch.setattr(
        periodic_gold_lambda,
        "_resolve_latest_reference_snapshot",
        lambda s3, bucket: "reference-1",
    )

    def fail(**kwargs):
        raise RuntimeError("candidate validation failed")

    monkeypatch.setattr(periodic_gold_lambda, "run_periodic_gold", fail)
    with pytest.raises(RuntimeError, match="candidate validation failed"):
        periodic_gold_lambda.handler(
            {"target_date": "2026-09-06"},
            SimpleNamespace(aws_request_id="id"),
        )
