"""Run a rolling-window Gold build and publish one run-level S3 pointer."""

from __future__ import annotations

import argparse
import json
import time
from collections import defaultdict
from datetime import UTC, datetime

import boto3
from backend.app.gold_baseline_sql import (
    BASELINE_SPECS,
    build_baseline_ctas,
    build_hq_store_daily_ctas,
    hq_validation_queries,
    periodic_inventory_settlement_query,
    periodic_reference_coverage_query,
    reference_table_queries,
    validation_queries,
)
from backend.app.gold_runner import (
    PeriodicGoldRun,
    candidate_table_name,
    current_pointer,
    generated_run_id,
    run_manifest_key,
)
from backend.app.gold_serving_materialization import (
    GoldServingMaterializer,
    daily_sales_query,
    resolved_baseline_query,
)
from backend.app.periodic_settlement import compute_settlement


class AthenaQueryRunner:
    def __init__(self, client, database: str, workgroup: str) -> None:
        self.client = client
        self.database = database
        self.workgroup = workgroup

    def execute(self, sql: str) -> str:
        query_id = self.client.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": self.database},
            WorkGroup=self.workgroup,
        )["QueryExecutionId"]
        while True:
            execution = self.client.get_query_execution(QueryExecutionId=query_id)[
                "QueryExecution"
            ]
            state = execution["Status"]["State"]
            if state == "SUCCEEDED":
                return query_id
            if state in {"FAILED", "CANCELLED"}:
                raise RuntimeError(execution["Status"].get("StateChangeReason", state))
            time.sleep(1)

    def scalar(self, query_id: str) -> int:
        rows = self.client.get_query_results(QueryExecutionId=query_id, MaxResults=2)[
            "ResultSet"
        ]["Rows"]
        return int(rows[1]["Data"][0].get("VarCharValue", "0")) if len(rows) > 1 else 0

    def rows(self, query_id: str) -> list[dict[str, str | None]]:
        result: list[dict[str, str | None]] = []
        header: list[str] = []
        paginator = self.client.get_paginator("get_query_results")
        for page in paginator.paginate(QueryExecutionId=query_id):
            for row in page.get("ResultSet", {}).get("Rows", []):
                values = [item.get("VarCharValue") for item in row.get("Data", [])]
                if not header:
                    header = [str(value) for value in values]
                    continue
                if values == header:
                    continue
                result.append(dict(zip(header, values, strict=False)))
        return result

    def query_rows(self, sql: str) -> list[dict[str, str | None]]:
        return self.rows(self.execute(sql))


class S3PublicationStore:
    def __init__(self, client, bucket: str) -> None:
        self.client = client
        self.bucket = bucket

    def read_current(self) -> dict[str, object] | None:
        try:
            body = self.client.get_object(Bucket=self.bucket, Key="gold/current.json")[
                "Body"
            ].read()
        except self.client.exceptions.NoSuchKey:
            return None
        return json.loads(body)

    def write_json(self, key: str, document: dict[str, object]) -> None:
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=json.dumps(document, ensure_ascii=False, indent=2).encode(),
            ContentType="application/json",
        )

    def delete_prefix(self, prefix: str) -> None:
        token = None
        while True:
            kwargs = {"Bucket": self.bucket, "Prefix": prefix}
            if token:
                kwargs["ContinuationToken"] = token
            response = self.client.list_objects_v2(**kwargs)
            objects = [{"Key": item["Key"]} for item in response.get("Contents", [])]
            if objects:
                self.client.delete_objects(
                    Bucket=self.bucket, Delete={"Objects": objects, "Quiet": True}
                )
            if not response.get("IsTruncated"):
                return
            token = response["NextContinuationToken"]


def run_periodic_gold(
    *,
    database: str,
    workgroup: str,
    bucket: str,
    as_of: datetime,
    reference_snapshot_id: str,
    processing_run_id: str | None = None,
    history_window_days: int = 84,
    region: str | None = None,
    athena_client=None,
    s3_client=None,
    dynamodb_client=None,
    realtime_table_name: str | None = None,
    kinesis_client=None,
    settlement_stream_name: str | None = None,
) -> dict[str, object]:
    """Execute one Periodic Gold run for CLI and Lambda callers."""
    run = PeriodicGoldRun(
        processing_run_id or generated_run_id(),
        reference_snapshot_id,
        as_of,
        history_window_days,
    )
    athena = AthenaQueryRunner(
        athena_client or boto3.client("athena", region_name=region),
        database,
        workgroup,
    )
    publication = S3PublicationStore(
        s3_client or boto3.client("s3", region_name=region), bucket
    )
    manifest = run.manifest(status="RUNNING", phase="PREPARE")
    previous_current = None

    def save_manifest() -> None:
        publication.write_json(run_manifest_key(run), manifest)

    try:
        for sql in reference_table_queries(
            database=database,
            bucket=bucket,
            snapshot_id=run.reference_snapshot_id,
        ):
            athena.execute(sql)
        manifest["phase"] = "REFERENCE_READY"
        save_manifest()
        coverage = athena.scalar(
            athena.execute(
                periodic_reference_coverage_query(
                    database=database,
                    as_of=run.as_of.isoformat(),
                    history_window_days=run.history_window_days,
                )
            )
        )
        if coverage:
            raise RuntimeError(f"reference coverage failed: {coverage}")
        manifest["phase"] = "BUILD_CANDIDATES"
        save_manifest()
        datasets: dict[str, object] = {}
        for spec in BASELINE_SPECS:
            table = candidate_table_name(spec.dataset, run.processing_run_id)
            location = (
                f"s3://{bucket}/gold/{spec.dataset}/runs/{run.processing_run_id}/"
            )
            athena.execute(f"DROP TABLE IF EXISTS {database}.{table}")
            publication.delete_prefix(
                f"gold/{spec.dataset}/runs/{run.processing_run_id}/"
            )
            ctas_id = athena.execute(
                build_baseline_ctas(
                    spec,
                    database=database,
                    as_of=run.as_of.isoformat(),
                    history_window_days=run.history_window_days,
                    processing_run_id=run.processing_run_id,
                    output_location=location,
                    output_table=table,
                )
            )
            evidence: dict[str, object] = {
                "candidate_location": location,
                "ctas_query_execution_id": ctas_id,
            }
            for name, sql in validation_queries(
                spec, database=database, table_name=table
            ):
                value = athena.scalar(athena.execute(sql))
                evidence[name.split(":", 1)[1]] = value
                if name.endswith("row_count") and value == 0:
                    raise RuntimeError(f"{name}: NO_ELIGIBLE_DATA")
                if name.endswith(("invalid_metrics", "duplicate_grain")) and value:
                    raise RuntimeError(f"{name}: {value}")
            datasets[spec.dataset] = evidence
        hq_table = candidate_table_name(
            "hq_store_daily_performance", run.processing_run_id
        )
        hq_location = (
            f"s3://{bucket}/gold/hq_store_daily_performance/runs/"
            f"{run.processing_run_id}/"
        )
        hq_id = athena.execute(
            build_hq_store_daily_ctas(
                database=database,
                processing_run_id=run.processing_run_id,
                output_location=hq_location,
                as_of=run.as_of.isoformat(),
                history_window_days=run.history_window_days,
                output_table=hq_table,
            )
        )
        hq_evidence = {
            "candidate_location": hq_location,
            "ctas_query_execution_id": hq_id,
        }
        for name, sql in hq_validation_queries(database=database, table_name=hq_table):
            value = athena.scalar(athena.execute(sql))
            hq_evidence[name.split(":", 1)[1]] = value
            if name.endswith("row_count") and value == 0:
                raise RuntimeError("hq_store_daily_performance: NO_ELIGIBLE_DATA")
            if name.endswith(("invalid_metrics", "duplicate_grain")) and value:
                raise RuntimeError(f"{name}: {value}")
        datasets["hq_store_daily_performance"] = hq_evidence
        manifest["datasets"] = datasets
        manifest["phase"] = "PUBLISH"
        previous_current = publication.read_current()
        manifest["previous_current"] = previous_current
        publication.write_json("gold/current.json", current_pointer(bucket, run))
        manifest["phase"] = "MATERIALIZE"
        if dynamodb_client is not None and realtime_table_name:
            materializer = GoldServingMaterializer(
                dynamodb_client, table_name=realtime_table_name
            )
            baseline_rows = athena.query_rows(
                resolved_baseline_query(
                    database=database, processing_run_id=run.processing_run_id
                )
            )
            daily_rows = athena.query_rows(
                daily_sales_query(
                    database=database, processing_run_id=run.processing_run_id
                )
            )
            materializer.materialize(
                baseline_rows,
                processing_run_id=run.processing_run_id,
                gold_as_of=run.as_of,
                daily_rows=daily_rows,
            )
        # Inventory current state is never written directly by Batch.  Emit
        # only authoritative settlement messages; Flink remains the sole
        # writer of the realtime inventory projection.
        if (
            dynamodb_client is not None
            and realtime_table_name
            and kinesis_client is not None
            and settlement_stream_name
        ):
            manifest["phase"] = "SETTLEMENT"
            movement_rows = athena.query_rows(
                periodic_inventory_settlement_query(
                    database=database,
                    as_of=run.as_of.isoformat(),
                    history_window_days=run.history_window_days,
                )
            )
            grouped: dict[tuple[str, str], list[dict[str, str | None]]] = defaultdict(
                list
            )
            for row in movement_rows:
                store_id = row.get("store_id")
                ingredient_id = row.get("ingredient_id")
                if store_id and ingredient_id:
                    grouped[(store_id, ingredient_id)].append(row)
            payloads: list[dict[str, object]] = []
            for (store_id, ingredient_id), rows in grouped.items():
                current = dynamodb_client.get_item(
                    TableName=realtime_table_name,
                    Key={
                        "PK": {"S": f"STORE#{store_id}"},
                        "SK": {"S": f"INGREDIENT#{ingredient_id}"},
                    },
                    ProjectionExpression="settled_sequence, settlement_version",
                ).get("Item", {})
                current_sequence = int(current.get("settled_sequence", {}).get("N", 0))
                current_version = int(current.get("settlement_version", {}).get("N", 0))
                settlement = compute_settlement(
                    rows,
                    current_settled_sequence=current_sequence,
                    current_settlement_version=current_version,
                    store_id=store_id,
                    ingredient_id=ingredient_id,
                )
                if settlement is None:
                    continue
                payload = {
                    "message_type": "inventory_settlement",
                    "store_id": settlement.store_id,
                    "ingredient_id": settlement.ingredient_id,
                    "settled_sequence": settlement.settled_sequence,
                    "settled_quantity": format(settlement.settled_quantity, "f"),
                    "settlement_version": settlement.settlement_version,
                    "settled_at": datetime.now(UTC).isoformat(),
                    "reconciliation_run_id": run.processing_run_id,
                    "settlement_source": "PERIODIC_BATCH",
                }
                payloads.append(payload)
            if payloads:
                response = kinesis_client.put_records(
                    StreamName=settlement_stream_name,
                    Records=[
                        {
                            "PartitionKey": (
                                f"{item['store_id']}#{item['ingredient_id']}"
                            ),
                            "Data": json.dumps(item).encode("utf-8"),
                        }
                        for item in payloads
                    ],
                )
                failed = int(response.get("FailedRecordCount", 0))
                if failed:
                    raise RuntimeError(
                        f"periodic settlement publish failed: {failed}/{len(payloads)}"
                    )
            manifest["inventory_settlements_published"] = len(payloads)
        manifest["phase"] = "VERIFY"
        current = publication.read_current()
        if current != current_pointer(bucket, run):
            raise RuntimeError("current pointer verification failed")
        manifest["status"] = "COMPLETE"
        manifest["phase"] = "COMPLETE"
        manifest["completed_at"] = datetime.now(UTC).isoformat()
        save_manifest()
        return manifest
    except Exception as error:
        if (
            manifest.get("phase") in {"MATERIALIZE", "SETTLEMENT", "VERIFY"}
            and previous_current is not None
        ):
            publication.write_json("gold/current.json", previous_current)
            manifest["rollback"] = "previous_current_restored"
        manifest["status"] = "FAILED"
        manifest["error"] = str(error)[:500]
        manifest["completed_at"] = datetime.now(UTC).isoformat()
        save_manifest()
        raise


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--database", required=True)
    parser.add_argument("--workgroup", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--as-of", required=True)
    parser.add_argument("--reference-snapshot-id", required=True)
    parser.add_argument("--processing-run-id")
    parser.add_argument("--history-window-days", type=int, default=84)
    parser.add_argument("--region")
    args = parser.parse_args()
    as_of = datetime.fromisoformat(args.as_of.replace("Z", "+00:00"))
    manifest = run_periodic_gold(
        database=args.database,
        workgroup=args.workgroup,
        bucket=args.bucket,
        as_of=as_of,
        reference_snapshot_id=args.reference_snapshot_id,
        processing_run_id=args.processing_run_id,
        history_window_days=args.history_window_days,
        region=args.region,
    )
    print(json.dumps(manifest, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
