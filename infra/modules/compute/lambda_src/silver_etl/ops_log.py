"""TRE-32 Processing Traceability: append-only ``ops_processing_run`` log.

Every ``handler()`` invocation of the Silver ETL Lambda -- the daily
``realtime_date``/``historical_run`` batch, and every individual Historical
rebuild phase (``prepare``, ``build_candidate``, ..., ``publish_fact_*``,
``verify_publish``, ``rollback_published``, ``mark_failed``) -- writes exactly
one row here on completion, success or failure. This is a queryable audit
history meant for Athena (see
``infra/stacks/application-batch/ops_tables.tf`` for the Glue table this must
stay path-compatible with), and is a different thing from
``rebuild_artifacts.py``'s ``manifest.json``: the manifest is one JSON object
per ``processing_run_id`` that gets overwritten as a rebuild progresses (it
exists so a rebuild can resume/roll back), while this log is append-only and
spans every run and every phase, forever.

Layout this module writes (and ``ops_tables.tf`` must stay compatible with):

    ops/processing_run/run_date=YYYY-MM-DD/{processing_run_id}-{phase}-{request_id}.jsonl

* One row per Lambda invocation ("phase"), not one per whole Step Functions
  execution. The daily batch has a single phase, literally named ``"daily"``.
  A Historical rebuild has ~10 phases, each its own row, so per-phase
  latency/failure is directly queryable instead of requiring a manual read of
  one execution's manifest.json.
* ``run_date`` is the UTC date this row was written, used only to bound
  Athena scans -- it is NOT the batch's ``target_date``/``historical_run_id``.
* ``request_id`` is the Lambda context's ``aws_request_id``. Including it in
  the object key guarantees a retried invocation of the same
  ``processing_run_id``/``phase`` never overwrites a prior attempt's row --
  this is an audit log, not an upsert table like the Silver Fact tables.
* This module must never raise. Losing one observability row is acceptable;
  breaking the Bronze -> Silver pipeline it is observing is not. See the
  ``try/except`` in ``log_processing_run_event`` below.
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
    the Silver ETL invocation it is describing. On any error this prints a
    warning (visible in CloudWatch Logs) and returns.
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
            # Stored as a JSON-encoded string, not a nested object: the daily
            # batch's result shape (read_counts/skipped_counts/mapped_counts/
            # deduped_counts/written) and a rebuild phase's manifest-derived
            # response (status/published_facts/manifest_key/...) don't share
            # a schema, and ops_tables.tf declares this column as `string` so
            # Athena can query either with json_extract(counts, '$....')
            # without committing to one fixed nested struct.
            "counts": json.dumps(counts, sort_keys=True) if counts is not None else None,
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
        print(f"[ops_log] failed to write processing_run event ({phase=}, {processing_run_id=}): {exc!r}")
