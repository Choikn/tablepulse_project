"""TRE-32 Processing Traceability: append-only ``ops_processing_run`` log.

Backend-package counterpart of
``infra/modules/compute/lambda_src/silver_etl/ops_log.py``. Both writers
target the exact same S3 layout and row schema (see
``infra/stacks/application-batch/ops_tables.tf`` for the Glue table both
must stay compatible with), so a query against ``ops_processing_run`` sees
one consistent shape no matter which Lambda wrote a given row.

This copy exists (instead of one shared module) because the two Lambdas are
packaged completely differently: the Periodic Gold Lambda's Docker image
COPYs the whole ``backend/`` package tree, so it naturally has access to
anything under ``backend/app`` (see ``periodic_gold_lambda.py``); the Silver
ETL Lambda is packaged as a flat, self-contained directory
(``infra/modules/compute/lambda_src/silver_etl/``) with zero dependency on
``backend/``. Keeping one small module duplicated per packaging style avoids
introducing cross-image COPY coupling between two Lambdas that are
otherwise built and deployed completely independently of one another.

Layout this module writes (must match ops_tables.tf):

    ops/processing_run/run_date=YYYY-MM-DD/{processing_run_id}-{phase}-{request_id}.jsonl

* One row per Lambda invocation ("phase"). Periodic Gold always logs
  ``phase="gold"``; the Silver ETL Lambda logs ``phase="daily"`` for its
  daily batch invocation or one of the Historical rebuild phase names.
* ``run_date`` is the UTC date this row was written, used only to bound
  Athena scans -- it is NOT the batch's ``target_date``.
* ``request_id`` is the Lambda context's ``aws_request_id``. Including it
  in the object key guarantees a retried invocation never overwrites a
  prior attempt's row -- this is an append-only audit log, not an upsert
  table like the Silver Fact tables or the Gold baseline tables.
* This module must never raise. Losing one observability row is
  acceptable; breaking the Periodic Gold (or Silver ETL) run it is
  observing is not. See the ``try/except`` in ``log_processing_run_event``
  below.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import boto3

_S3 = boto3.client("s3")


def utc_now_text() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _run_date(started_at: str) -> str:
    # started_at is already an ISO-8601 UTC string produced by
    # utc_now_text() (e.g. "2026-09-06T05:13:11.123456Z") - reuse its date
    # component instead of taking a second, slightly later timestamp.
    return started_at[:10]


def processing_run_key(
    processing_run_id: str, phase: str, request_id: str, started_at: str
) -> str:
    return (
        f"ops/processing_run/run_date={_run_date(started_at)}/"
        f"{processing_run_id}-{phase}-{request_id}.jsonl"
    )


def log_processing_run_event(
    bucket: str,
    *,
    processing_run_id: str,
    phase: str,
    status: str,
    started_at: str,
    request_id: str,
    input_mode: str | None = None,
    target_date: str | None = None,
    historical_run_id: str | None = None,
    execution_id: str | None = None,
    counts: dict[str, Any] | None = None,
    error: str | None = None,
) -> None:
    """Best-effort append of one ``ops_processing_run`` row.

    Never raises: a failure writing this observability row must never fail
    the Periodic Gold (or Silver ETL) invocation it is describing. On any
    error this prints a warning (visible in CloudWatch Logs) and returns.
    """
    try:
        row = {
            "processing_run_id": processing_run_id,
            "phase": phase,
            "status": status,
            "started_at": started_at,
            "finished_at": utc_now_text(),
            "request_id": request_id,
            "input_mode": input_mode,
            "target_date": target_date,
            "historical_run_id": historical_run_id,
            "execution_id": execution_id,
            "counts": (
                json.dumps(counts, sort_keys=True) if counts is not None else None
            ),
            "error": error,
        }
        key = processing_run_key(processing_run_id, phase, request_id, started_at)
        _S3.put_object(
            Bucket=bucket,
            Key=key,
            Body=(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n").encode(
                "utf-8"
            ),
            ContentType="application/x-ndjson",
        )
    except Exception as exc:  # noqa: BLE001 - observability must never break the pipeline
        print(
            "[ops_log] failed to write processing_run event "
            f"({phase=}, {processing_run_id=}): {exc!r}"
        )
