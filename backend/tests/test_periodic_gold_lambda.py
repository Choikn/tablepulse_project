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
    monkeypatch.setattr(
        periodic_gold_lambda.ops_log, "log_processing_run_event", lambda *a, **k: None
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
    monkeypatch.setattr(
        periodic_gold_lambda.ops_log, "log_processing_run_event", lambda *a, **k: None
    )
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
    monkeypatch.setattr(
        periodic_gold_lambda.ops_log, "log_processing_run_event", lambda *a, **k: None
    )

    def fail(**kwargs):
        raise RuntimeError("candidate validation failed")

    monkeypatch.setattr(periodic_gold_lambda, "run_periodic_gold", fail)
    with pytest.raises(RuntimeError, match="candidate validation failed"):
        periodic_gold_lambda.handler(
            {"target_date": "2026-09-06"},
            SimpleNamespace(aws_request_id="id"),
        )


# ---------------------------------------------------------------------------
# TRE-32: ops_processing_run logging around the Periodic Gold invocation
# ---------------------------------------------------------------------------
def test_handler_success_logs_succeeded_with_result_fields(monkeypatch) -> None:
    monkeypatch.setenv("GLUE_DATABASE_NAME", "db")
    monkeypatch.setenv("ATHENA_WORKGROUP_NAME", "wg")
    monkeypatch.setenv("LAKE_BUCKET_NAME", "tablepulse-lake")
    monkeypatch.setattr(periodic_gold_lambda.boto3, "client", lambda *a, **k: _S3())
    monkeypatch.setattr(
        periodic_gold_lambda,
        "_resolve_latest_reference_snapshot",
        lambda s3, bucket: "reference-1",
    )
    monkeypatch.setattr(
        periodic_gold_lambda, "run_periodic_gold", lambda **k: {"status": "COMPLETE"}
    )
    logged = {}
    monkeypatch.setattr(
        periodic_gold_lambda.ops_log,
        "log_processing_run_event",
        lambda bucket, **kwargs: logged.update(bucket=bucket, **kwargs),
    )

    periodic_gold_lambda.handler(
        {"target_date": "2026-09-06", "execution_id": "exec-abc"},
        SimpleNamespace(aws_request_id="request-123"),
    )

    assert logged["bucket"] == "tablepulse-lake"
    assert logged["phase"] == "gold"
    assert logged["status"] == "SUCCEEDED"
    assert logged["processing_run_id"] == "tre31-periodic-request-123"
    assert logged["target_date"] == "2026-09-06"
    # TRE-32: execution_id is how this row gets joined back to the
    # SilverETL row from the same daily Step Functions execution.
    assert logged["execution_id"] == "exec-abc"
    assert logged["counts"] == {
        "target_date": "2026-09-06",
        "as_of": "2026-09-07T00:00:00+09:00",
        "processing_run_id": "tre31-periodic-request-123",
        "reference_snapshot_id": "reference-1",
        "status": "COMPLETE",
        "manifest_key": (
            "ops/gold-runs/processing_run_id=tre31-periodic-request-123/manifest.json"
        ),
    }


def test_handler_failure_still_logs_failed_and_reraises(monkeypatch) -> None:
    monkeypatch.setenv("GLUE_DATABASE_NAME", "db")
    monkeypatch.setenv("ATHENA_WORKGROUP_NAME", "wg")
    monkeypatch.setenv("LAKE_BUCKET_NAME", "tablepulse-lake")
    monkeypatch.setattr(periodic_gold_lambda.boto3, "client", lambda *a, **k: _S3())
    monkeypatch.setattr(
        periodic_gold_lambda,
        "_resolve_latest_reference_snapshot",
        lambda s3, bucket: "reference-1",
    )

    def fail(**kwargs):
        raise RuntimeError("candidate validation failed")

    monkeypatch.setattr(periodic_gold_lambda, "run_periodic_gold", fail)
    logged = {}
    monkeypatch.setattr(
        periodic_gold_lambda.ops_log,
        "log_processing_run_event",
        lambda bucket, **kwargs: logged.update(bucket=bucket, **kwargs),
    )

    with pytest.raises(RuntimeError, match="candidate validation failed"):
        periodic_gold_lambda.handler(
            {"target_date": "2026-09-06", "execution_id": "exec-abc"},
            SimpleNamespace(aws_request_id="request-123"),
        )

    assert logged["status"] == "FAILED"
    assert logged["phase"] == "gold"
    assert logged["processing_run_id"] == "tre31-periodic-request-123"
    assert logged["execution_id"] == "exec-abc"
    assert "candidate validation failed" in logged["error"]


def test_invalid_input_still_logs_failed_via_fallback_processing_run_id(
    monkeypatch,
) -> None:
    # target_date is missing entirely, so _run_periodic_gold_invocation raises
    # before it ever computes its own processing_run_id -- the wrapper's
    # up-front, context-derived processing_run_id must be what gets logged.
    monkeypatch.setenv("GLUE_DATABASE_NAME", "db")
    monkeypatch.setenv("ATHENA_WORKGROUP_NAME", "wg")
    monkeypatch.setenv("LAKE_BUCKET_NAME", "tablepulse-lake")
    logged = {}
    monkeypatch.setattr(
        periodic_gold_lambda.ops_log,
        "log_processing_run_event",
        lambda bucket, **kwargs: logged.update(bucket=bucket, **kwargs),
    )

    with pytest.raises(ValueError):
        periodic_gold_lambda.handler({}, SimpleNamespace(aws_request_id="request-999"))

    assert logged["status"] == "FAILED"
    assert logged["processing_run_id"] == "tre31-periodic-request-999"
    assert logged["target_date"] is None
    assert logged["execution_id"] is None
