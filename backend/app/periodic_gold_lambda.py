"""AWS Lambda adapter for the shared Periodic Gold runner."""

from __future__ import annotations

import json
import os
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import boto3
from backend.app import ops_log
from backend.scripts.run_periodic_gold import run_periodic_gold
from botocore.exceptions import ClientError

KST = ZoneInfo("Asia/Seoul")


def _required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"missing required environment variable: {name}")
    return value


def _resolve_latest_reference_snapshot(s3, bucket: str) -> str:
    """Freeze the newest completed PostgreSQL reference snapshot for this run."""
    paginator = s3.get_paginator("list_objects_v2")
    candidates: list[tuple[datetime, str]] = []
    for page in paginator.paginate(Bucket=bucket, Prefix="reference/snapshot_id="):
        for item in page.get("Contents", []):
            key = item["Key"]
            if not key.endswith("/manifest.json"):
                continue
            document = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
            if document.get("source") != "postgresql-master":
                continue
            status = document.get("status")
            if status is not None and status != "COMPLETE":
                continue
            snapshot_id = document.get("snapshot_id")
            created_at = document.get("created_at")
            datasets = document.get("datasets", {})
            if not snapshot_id:
                continue
            if not datasets.get("store") or not datasets.get("area"):
                continue
            prefix = f"reference/snapshot_id={snapshot_id}"
            try:
                for dataset in ("store", "area"):
                    s3.head_object(
                        Bucket=bucket,
                        Key=f"{prefix}/{dataset}/data.jsonl",
                    )
            except ClientError as error:
                status_code = error.response.get("ResponseMetadata", {}).get(
                    "HTTPStatusCode"
                )
                code = error.response.get("Error", {}).get("Code")
                if status_code == 404 or code in {"404", "NoSuchKey", "NotFound"}:
                    continue
                raise
            created = (
                datetime.fromisoformat(str(created_at))
                if created_at
                else item["LastModified"]
            )
            candidates.append((created, str(snapshot_id)))
    if not candidates:
        raise RuntimeError("no completed PostgreSQL reference snapshot exists")
    return max(candidates)[1]


def handler(event: dict | None, context) -> dict[str, object]:
    """TRE-32: log exactly one ops_processing_run row per invocation, then
    dispatch to the real Periodic Gold run.

    ``processing_run_id`` is derived the same way
    ``_run_periodic_gold_invocation`` derives it -- purely from
    ``context.aws_request_id`` -- and computed here up front, so a row can
    still be logged even when input validation fails before the real run
    (and its own copy of processing_run_id) ever gets created.
    """
    started_at = ops_log.utc_now_text()
    request_id = getattr(context, "aws_request_id", None) or "unknown"
    processing_run_id = f"tre31-periodic-{request_id}"
    safe_event = event if isinstance(event, dict) else {}
    target_date = safe_event.get("target_date")
    # TRE-32: the daily state machine passes this through so Gold's row can
    # be joined back to the same execution as its preceding SilverETL row
    # (Gold's own processing_run_id is independent of the execution and
    # cannot be used for that join -- see infra/modules/batch/main.tf).
    execution_id = safe_event.get("execution_id")
    bucket = os.environ.get("LAKE_BUCKET_NAME")

    try:
        result = _run_periodic_gold_invocation(event, context)
    except Exception as exc:
        ops_log.log_processing_run_event(
            bucket,
            processing_run_id=processing_run_id,
            phase="gold",
            status="FAILED",
            started_at=started_at,
            request_id=request_id,
            target_date=target_date,
            execution_id=execution_id,
            error=repr(exc),
        )
        raise

    ops_log.log_processing_run_event(
        bucket,
        processing_run_id=result.get("processing_run_id", processing_run_id),
        phase="gold",
        status="SUCCEEDED",
        started_at=started_at,
        request_id=request_id,
        target_date=result.get("target_date", target_date),
        execution_id=execution_id,
        counts=result,
    )
    return result


def _run_periodic_gold_invocation(event: dict | None, context) -> dict[str, object]:
    payload = event or {}
    target_date_text = payload.get("target_date")
    if not target_date_text:
        raise ValueError("PeriodicGold requires SilverETL output target_date")
    try:
        target_date = date.fromisoformat(str(target_date_text))
    except ValueError as error:
        raise ValueError("target_date must use YYYY-MM-DD") from error

    history_window_days = int(payload.get("history_window_days", 84))
    if history_window_days <= 0:
        raise ValueError("history_window_days must be positive")

    # Silver's resolved business date is authoritative. The half-open Gold
    # interval ends at the next KST midnight, so both scheduled executions for
    # the same target date use the same deterministic cutoff.
    as_of = datetime.combine(target_date + timedelta(days=1), time.min, tzinfo=KST)
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    bucket = _required_env("LAKE_BUCKET_NAME")
    s3 = boto3.client("s3", region_name=region)
    realtime_table_name = os.environ.get("REALTIME_TABLE_NAME")
    settlement_stream_name = os.environ.get("SETTLEMENT_STREAM_NAME")
    dynamodb = (
        boto3.client("dynamodb", region_name=region) if realtime_table_name else None
    )
    kinesis = (
        boto3.client("kinesis", region_name=region) if settlement_stream_name else None
    )
    reference_snapshot_id = payload.get("reference_snapshot_id")
    if not reference_snapshot_id:
        reference_snapshot_id = _resolve_latest_reference_snapshot(s3, bucket)
    request_id = getattr(context, "aws_request_id", None)
    if not request_id:
        raise ValueError("Lambda context must provide aws_request_id")
    processing_run_id = f"tre31-periodic-{request_id}"

    manifest = run_periodic_gold(
        database=_required_env("GLUE_DATABASE_NAME"),
        workgroup=_required_env("ATHENA_WORKGROUP_NAME"),
        bucket=bucket,
        as_of=as_of,
        reference_snapshot_id=str(reference_snapshot_id),
        processing_run_id=processing_run_id,
        history_window_days=history_window_days,
        region=region,
        s3_client=s3,
        dynamodb_client=dynamodb,
        realtime_table_name=realtime_table_name,
        kinesis_client=kinesis,
        settlement_stream_name=settlement_stream_name,
    )
    return {
        "target_date": target_date.isoformat(),
        "as_of": as_of.isoformat(),
        "processing_run_id": processing_run_id,
        "reference_snapshot_id": reference_snapshot_id,
        "status": manifest["status"],
        "manifest_key": (
            f"ops/gold-runs/processing_run_id={processing_run_id}/manifest.json"
        ),
    }
