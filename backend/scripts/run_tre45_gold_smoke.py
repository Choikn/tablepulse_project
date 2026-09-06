"""Run TRE-45 Gold baseline smoke against existing Historical Silver data."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import boto3

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _wait_for_query(athena, query_execution_id: str) -> dict[str, object]:
    while True:
        response = athena.get_query_execution(QueryExecutionId=query_execution_id)
        execution = response["QueryExecution"]
        state = execution["Status"]["State"]
        if state == "SUCCEEDED":
            return execution
        if state in {"FAILED", "CANCELLED"}:
            reason = execution["Status"].get("StateChangeReason", "unknown")
            raise RuntimeError(f"Athena query {state}: {reason}")
        time.sleep(1.0)


def _run_query(athena, *, sql: str, database: str, workgroup: str) -> str:
    response = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        WorkGroup=workgroup,
    )
    query_execution_id = response["QueryExecutionId"]
    _wait_for_query(athena, query_execution_id)
    return query_execution_id


def _first_data_value(athena, query_execution_id: str) -> str | None:
    response = athena.get_query_results(
        QueryExecutionId=query_execution_id,
        MaxResults=2,
    )
    rows = response["ResultSet"]["Rows"]
    if len(rows) < 2:
        return None
    values = rows[1].get("Data", [])
    return values[0].get("VarCharValue") if values else None


def _delete_prefix(s3, *, bucket: str, prefix: str) -> None:
    token = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        response = s3.list_objects_v2(**kwargs)
        objects = [{"Key": item["Key"]} for item in response.get("Contents", [])]
        if objects:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})
        if not response.get("IsTruncated"):
            return
        token = response["NextContinuationToken"]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--database", required=True)
    parser.add_argument("--workgroup", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--historical-run-id", required=True)
    parser.add_argument("--processing-run-id", required=True)
    parser.add_argument("--reference-snapshot-id", required=True)
    parser.add_argument("--region", default=None)
    args = parser.parse_args()

    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))

    from backend.app.gold_baseline_sql import (
        BASELINE_SPECS,
        _identifier,
        _table_name,
        build_baseline_ctas,
        reference_coverage_query,
        reference_table_queries,
        validation_queries,
    )

    athena = boto3.client("athena", region_name=args.region)
    s3 = boto3.client("s3", region_name=args.region)

    for sql in reference_table_queries(
        database=args.database,
        bucket=args.bucket,
        snapshot_id=args.reference_snapshot_id,
    ):
        _run_query(athena, sql=sql, database=args.database, workgroup=args.workgroup)

    coverage_id = _run_query(
        athena,
        sql=reference_coverage_query(
            database=args.database,
            historical_run_id=args.historical_run_id,
        ),
        database=args.database,
        workgroup=args.workgroup,
    )
    unresolved = int(_first_data_value(athena, coverage_id) or "0")
    if unresolved:
        raise RuntimeError(f"reference coverage failed: {unresolved} unresolved stores")

    evidence: dict[str, object] = {
        "historical_run_id": args.historical_run_id,
        "processing_run_id": args.processing_run_id,
        "reference_snapshot_id": args.reference_snapshot_id,
        "datasets": {},
    }

    for spec in BASELINE_SPECS:
        table = _table_name(
            _identifier(args.database, "database"),
            _identifier(spec.dataset, "dataset"),
        )
        _run_query(
            athena,
            sql=f"DROP TABLE IF EXISTS {table}",
            database=args.database,
            workgroup=args.workgroup,
        )
        prefix = f"gold/{spec.dataset}/current/"
        _delete_prefix(s3, bucket=args.bucket, prefix=prefix)
        output_location = f"s3://{args.bucket}/{prefix}"
        ctas_id = _run_query(
            athena,
            sql=build_baseline_ctas(
                spec,
                database=args.database,
                historical_run_id=args.historical_run_id,
                processing_run_id=args.processing_run_id,
                output_location=output_location,
            ),
            database=args.database,
            workgroup=args.workgroup,
        )
        dataset_evidence: dict[str, object] = {"ctas_query_execution_id": ctas_id}
        for name, sql in validation_queries(spec, database=args.database):
            validation_id = _run_query(
                athena,
                sql=sql,
                database=args.database,
                workgroup=args.workgroup,
            )
            value = int(_first_data_value(athena, validation_id) or "0")
            dataset_evidence[name.split(":", 1)[1]] = value
            if name.endswith("invalid_metrics") and value != 0:
                raise RuntimeError(f"{name} returned {value}")
            if name.endswith("duplicate_grain") and value != 0:
                raise RuntimeError(f"{name} returned {value}")
        evidence["datasets"][spec.dataset] = dataset_evidence

    manifest_key = (
        f"ops/gold-smoke/processing_run_id={args.processing_run_id}/manifest.json"
    )
    s3.put_object(
        Bucket=args.bucket,
        Key=manifest_key,
        Body=json.dumps(evidence, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    evidence["manifest"] = f"s3://{args.bucket}/{manifest_key}"
    print(json.dumps(evidence, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
