#!/usr/bin/env python3
"""Run the isolated TABLEPULSE targeted-reconciliation video demo.

The script deliberately stores one valid inventory event in Bronze without
publishing that event to the realtime stream.  It never writes business state
to DynamoDB or PostgreSQL.  Recovery is performed only by the deployed TRE-29
Step Functions -> settlement Kinesis -> Flink path.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

REGION = "ca-central-1"
LAKE_BUCKET = "tablepulse-lake"
DATABASE = "tablepulse_dev_lake"
WORKGROUP = "tablepulse-dev-batch"
ATHENA_OUTPUT = "s3://tablepulse-lake/system/athena-query-results/"
EVENT_STREAM = "tablepulse-restaurant-events"
SETTLEMENT_STREAM = "tablepulse-settlement-events"
REALTIME_TABLE = "tablepulse-realtime"
FLINK_APPLICATION = "tablepulse-realtime"
STATE_MACHINE_ARN = (
    "arn:aws:states:ca-central-1:827913617635:"
    "stateMachine:tablepulse-dev-targeted-settlement"
)
KST = timezone(timedelta(hours=9))


def _client(name: str):
    return boto3.client(name, region_name=REGION)


def _run_id(value: str | None) -> str:
    if value:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", value):
            raise ValueError("run id must match [A-Za-z0-9_-]{1,48}")
        return value
    return datetime.now(UTC).strftime("recon-demo-%Y%m%dT%H%M%SZ")


def _identity(run_id: str) -> tuple[str, str]:
    suffix = re.sub(r"[^A-Za-z0-9]", "", run_id)[-24:].upper()
    return f"RECON-DEMO-{suffix}", f"ING-RECON-{suffix}"


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _window(value: datetime) -> tuple[datetime, datetime]:
    start = value.replace(
        minute=(value.minute // 5) * 5,
        second=0,
        microsecond=0,
    )
    return start, start + timedelta(minutes=5)


def _event(
    *,
    run_id: str,
    event_id: str,
    event_type: str,
    store_id: str,
    ingredient_id: str,
    sequence: int,
    remaining: str,
    at: datetime,
) -> dict[str, object]:
    if event_type == "inventory_received":
        data: dict[str, object] = {
            "purchase_order_id": f"PO-{run_id}",
            "store_id": store_id,
            "supplier_id": "SUPPLIER-RECON-DEMO",
            "ingredient_id": ingredient_id,
            "received_quantity": "10000",
            "unit": "g",
            "remaining_quantity": remaining,
            "inventory_sequence": sequence,
            "purchase_order_sequence": 1,
        }
    else:
        data = {
            "store_id": store_id,
            "order_id": f"ORDER-LOST-{run_id}",
            "ingredient_id": ingredient_id,
            "consumed_quantity": "500",
            "unit": "g",
            "remaining_quantity": remaining,
            "inventory_sequence": sequence,
        }
    return {
        "schema_version": "1.0",
        "event_id": event_id,
        "event_type": event_type,
        "domain": "restaurant",
        "source": "backend",
        "occurred_at": _iso(at),
        "run_id": run_id,
        "data": data,
        "ingested_at": _iso(at),
    }


def _ddb_item(store_id: str, ingredient_id: str) -> dict[str, object] | None:
    response = _client("dynamodb").get_item(
        TableName=REALTIME_TABLE,
        Key={
            "PK": {"S": f"STORE#{store_id}"},
            "SK": {"S": f"INGREDIENT#{ingredient_id}"},
        },
        ConsistentRead=True,
    )
    raw = response.get("Item")
    if not raw:
        return None

    def number(name: str) -> int | Decimal | None:
        cell = raw.get(name)
        if not cell or "N" not in cell:
            return None
        value = Decimal(cell["N"])
        return int(value) if value == value.to_integral() else value

    def string(name: str) -> str | None:
        cell = raw.get(name)
        return cell.get("S") if cell else None

    return {
        "current_quantity_projection": number("current_quantity_projection"),
        "last_applied_sequence": number("last_applied_sequence"),
        "settled_sequence": number("settled_sequence"),
        "settled_quantity": number("settled_quantity"),
        "settlement_version": number("settlement_version"),
        "quantity_basis": string("quantity_basis"),
        "provisional_updated_at": string("provisional_updated_at"),
    }


def _wait_for_quantity(
    store_id: str,
    ingredient_id: str,
    expected: Decimal,
    timeout: int = 150,
) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        item = _ddb_item(store_id, ingredient_id)
        if item and Decimal(str(item["current_quantity_projection"])) == expected:
            return item
        time.sleep(3)
    raise TimeoutError(f"DynamoDB did not reach quantity {expected} in {timeout}s")


def _athena_rows(query: str) -> tuple[str, list[dict[str, str]]]:
    athena = _client("athena")
    started = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": DATABASE},
        WorkGroup=WORKGROUP,
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
    )
    query_id = started["QueryExecutionId"]
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        execution = athena.get_query_execution(QueryExecutionId=query_id)
        state = execution["QueryExecution"]["Status"]["State"]
        if state == "SUCCEEDED":
            break
        if state in {"FAILED", "CANCELLED"}:
            reason = execution["QueryExecution"]["Status"].get("StateChangeReason", "")
            raise RuntimeError(f"Athena {query_id} {state}: {reason}")
        time.sleep(1)
    else:
        raise TimeoutError(f"Athena query {query_id} timed out")

    output: list[dict[str, str]] = []
    token: str | None = None
    header: list[str] | None = None
    while True:
        kwargs: dict[str, object] = {"QueryExecutionId": query_id}
        if token:
            kwargs["NextToken"] = token
        page = athena.get_query_results(**kwargs)
        for row in page["ResultSet"]["Rows"]:
            values = [cell.get("VarCharValue", "") for cell in row["Data"]]
            if header is None:
                header = values
                continue
            output.append(dict(zip(header, values, strict=False)))
        token = page.get("NextToken")
        if not token:
            return query_id, output


def _bronze_rows(store_id: str, ingredient_id: str, at: datetime):
    kst = at.astimezone(KST)
    query = f"""
SELECT
  try_cast(json_extract_scalar(data, '$.inventory_sequence') AS bigint)
    AS inventory_sequence,
  json_extract_scalar(data, '$.remaining_quantity') AS remaining_quantity,
  event_id,
  part_event_type AS event_type
FROM {DATABASE}.bronze_events
WHERE part_source = 'realtime'
  AND part_event_type IN ('inventory_consumed', 'inventory_received')
  AND year = '{kst:%Y}' AND month = '{kst:%m}' AND day = '{kst:%d}'
  AND json_extract_scalar(data, '$.store_id') = '{store_id}'
  AND json_extract_scalar(data, '$.ingredient_id') = '{ingredient_id}'
ORDER BY inventory_sequence
""".strip()
    return _athena_rows(query)


def _put_seed(event: dict[str, object], store_id: str, ingredient_id: str) -> None:
    _client("kinesis").put_record(
        StreamName=EVENT_STREAM,
        PartitionKey=f"inventory:{store_id}:{ingredient_id}",
        Data=json.dumps(event, separators=(",", ":")).encode(),
    )


def _put_bronze_only(
    event: dict[str, object], run_id: str, at: datetime
) -> tuple[str, datetime]:
    s3 = _client("s3")
    marker_key = f"ops/demo_reconciliation/{run_id}.json"
    try:
        marker_response = s3.get_object(Bucket=LAKE_BUCKET, Key=marker_key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") not in {"404", "NoSuchKey"}:
            raise
    else:
        marker = json.loads(marker_response["Body"].read())
        return marker["bronze_key"], datetime.fromisoformat(marker["event_at"])

    kst = at.astimezone(KST)
    key = (
        "bronze/event_type=inventory_consumed/source=realtime/"
        f"year={kst:%Y}/month={kst:%m}/day={kst:%d}/hour={kst:%H}/"
        f"{run_id}-bronze-only.jsonl"
    )
    try:
        s3.head_object(Bucket=LAKE_BUCKET, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") not in {"404", "NoSuchKey"}:
            raise
        s3.put_object(
            Bucket=LAKE_BUCKET,
            Key=key,
            Body=(json.dumps(event, separators=(",", ":")) + "\n").encode(),
            ContentType="application/x-ndjson",
            Metadata={"tablepulse-demo": "realtime-loss"},
        )
    s3.put_object(
        Bucket=LAKE_BUCKET,
        Key=marker_key,
        Body=json.dumps(
            {"run_id": run_id, "bronze_key": key, "event_at": at.isoformat()}
        ).encode(),
        ContentType="application/json",
    )
    return key, at


def _latest_iterator() -> tuple[object, str]:
    kinesis = _client("kinesis")
    summary = kinesis.describe_stream_summary(StreamName=SETTLEMENT_STREAM)
    arn = summary["StreamDescriptionSummary"]["StreamARN"]
    shards = kinesis.list_shards(StreamARN=arn)["Shards"]
    iterator = kinesis.get_shard_iterator(
        StreamName=SETTLEMENT_STREAM,
        ShardId=shards[0]["ShardId"],
        ShardIteratorType="LATEST",
    )["ShardIterator"]
    return kinesis, iterator


def _wait_settlement(kinesis, iterator: str, store_id: str, timeout: int = 90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = kinesis.get_records(ShardIterator=iterator, Limit=100)
        iterator = response["NextShardIterator"]
        for record in response["Records"]:
            message = json.loads(record["Data"])
            if message.get("store_id") == store_id:
                return message
        time.sleep(1)
    raise TimeoutError("settlement record was not observed within 90s")


def _start_execution(
    run_id: str,
    store_id: str,
    ingredient_id: str,
    window_start: datetime,
    window_end: datetime,
) -> str:
    sfn = _client("stepfunctions")
    name = re.sub(r"[^A-Za-z0-9_-]", "_", run_id)[:80]
    payload = {
        "run_id": run_id,
        "store_id": store_id,
        "ingredient_id": ingredient_id,
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "safe_cutoff_hint": 1,
        "reasons": ["demo_bronze_event_missing_from_realtime"],
    }
    try:
        response = sfn.start_execution(
            stateMachineArn=STATE_MACHINE_ARN,
            name=name,
            input=json.dumps(payload),
        )
        return response["executionArn"]
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ExecutionAlreadyExists":
            raise
        return STATE_MACHINE_ARN.replace(":stateMachine:", ":execution:") + f":{name}"


def _execution_arn(run_id: str) -> str:
    name = re.sub(r"[^A-Za-z0-9_-]", "_", run_id)[:80]
    return STATE_MACHINE_ARN.replace(":stateMachine:", ":execution:") + f":{name}"


def _wait_execution(execution_arn: str, timeout: int = 360) -> dict[str, object]:
    sfn = _client("stepfunctions")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        execution = sfn.describe_execution(executionArn=execution_arn)
        if execution["status"] == "SUCCEEDED":
            return execution
        if execution["status"] in {"FAILED", "TIMED_OUT", "ABORTED"}:
            raise RuntimeError(
                f"execution {execution_arn} ended {execution['status']}: "
                f"{execution.get('error', '')} {execution.get('cause', '')}"
            )
        time.sleep(5)
    raise TimeoutError(f"Step Functions execution exceeded {timeout}s")


def _print_state(label: str, expected: Decimal, item: dict[str, object]) -> None:
    actual = Decimal(str(item["current_quantity_projection"]))
    print(f"\n=== {label} ===")
    print(f"Bronze Expected : {expected}")
    print(f"Realtime Actual : {actual}")
    print(f"Difference      : {actual - expected:+}")
    print(f"last_applied_sequence : {item['last_applied_sequence']}")
    print(f"settled_sequence      : {item['settled_sequence']}")
    print(f"settled_quantity      : {item['settled_quantity']}")
    print(f"settlement_version     : {item['settlement_version']}")
    print(f"quantity_basis         : {item['quantity_basis']}")


def run(run_id: str) -> int:
    store_id, ingredient_id = _identity(run_id)
    event_ns = uuid.uuid5(uuid.NAMESPACE_URL, f"tablepulse:{run_id}")
    seed_id = str(uuid.uuid5(event_ns, "seed"))
    lost_id = str(uuid.uuid5(event_ns, "lost"))
    now = datetime.now(UTC)
    window_start, window_end = _window(now)

    seed = _event(
        run_id=run_id,
        event_id=seed_id,
        event_type="inventory_received",
        store_id=store_id,
        ingredient_id=ingredient_id,
        sequence=1,
        remaining="10000",
        at=now,
    )
    lost = _event(
        run_id=run_id,
        event_id=lost_id,
        event_type="inventory_consumed",
        store_id=store_id,
        ingredient_id=ingredient_id,
        sequence=2,
        remaining="9500",
        at=now + timedelta(milliseconds=1),
    )

    print("TABLEPULSE RECONCILIATION DEMO")
    print(f"RUN_ID     {run_id}")
    print(f"STORE      {store_id}")
    print(f"INGREDIENT {ingredient_id}")
    print(f"WINDOW     {_iso(window_start)} .. {_iso(window_end)}")

    existing = _ddb_item(store_id, ingredient_id)
    if existing is None:
        print("\n[1/4] Publishing sequence 1 through normal realtime Kinesis...")
        _put_seed(seed, store_id, ingredient_id)
        before = _wait_for_quantity(store_id, ingredient_id, Decimal(10000))
    else:
        before = existing
        print("\n[1/4] Existing isolated seed found; publish skipped.")

    print("Injecting sequence 2 as a bounded Bronze-only delivery...")
    bronze_key, bronze_at = _put_bronze_only(lost, run_id, now)
    print(f"Bronze event : STORED s3://{LAKE_BUCKET}/{bronze_key}")
    print("Realtime path: INTENTIONALLY SKIPPED")

    query_id, rows = _bronze_rows(store_id, ingredient_id, bronze_at)
    target = next(
        (row for row in rows if row.get("event_id") == lost_id),
        None,
    )
    if target is None:
        raise RuntimeError("Bronze-only event is not visible through Athena")
    expected = Decimal(target["remaining_quantity"])
    _print_state("BEFORE RECONCILIATION", expected, before)
    if Decimal(str(before["current_quantity_projection"])) == expected:
        execution_arn = _execution_arn(run_id)
        try:
            previous = _client("stepfunctions").describe_execution(
                executionArn=execution_arn
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") != "ExecutionDoesNotExist":
                raise
        else:
            if previous["status"] == "SUCCEEDED":
                print("STATUS: ALREADY RECONCILED")
                print(f"Execution: {execution_arn}")
                print("REVERIFY: PASS (idempotent retry; no event republished)")
                return 0
        raise RuntimeError("failure injection did not create a mismatch")
    print("STATUS: MISMATCH DETECTED")
    print(f"Athena query: {query_id}")

    print("\n[2/4] Starting existing targeted-settlement state machine...")
    kinesis, iterator = _latest_iterator()
    execution_arn = _start_execution(
        run_id,
        store_id,
        ingredient_id,
        window_start,
        window_end,
    )
    print(f"Execution: {execution_arn}")
    settlement = _wait_settlement(kinesis, iterator, store_id)
    print("Settlement published:")
    print(json.dumps(settlement, indent=2, ensure_ascii=False))

    print("\n[3/4] Waiting for Flink application and ReVerify...")
    execution = _wait_execution(execution_arn)
    after = _wait_for_quantity(store_id, ingredient_id, expected)
    flink = _client("kinesisanalyticsv2").describe_application(
        ApplicationName=FLINK_APPLICATION
    )["ApplicationDetail"]
    print(
        f"Step Functions: {execution['status']} | "
        f"Flink: {flink['ApplicationStatus']} v{flink['ApplicationVersionId']}"
    )

    print("\n[4/4] ReVerify")
    query_after, rows_after = _bronze_rows(store_id, ingredient_id, bronze_at)
    expected_after = max(
        rows_after,
        key=lambda row: int(row["inventory_sequence"]),
    )["remaining_quantity"]
    _print_state("AFTER RECONCILIATION", Decimal(expected_after), after)
    resolved = (
        Decimal(str(after["current_quantity_projection"])) == Decimal(expected_after)
        and int(after["settled_sequence"] or 0) >= int(settlement["settled_sequence"])
        and int(after["settlement_version"] or 0)
        >= int(settlement["settlement_version"])
        and after["quantity_basis"] == "settled"
    )
    print(f"Athena query: {query_after}")
    print(f"REVERIFY: {'PASS' if resolved else 'FAIL'}")
    print(f"RESULT: {'RECONCILIATION PASS' if resolved else 'RECONCILIATION FAIL'}")
    return 0 if resolved else 1


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run an isolated TRE-29 reconciliation recovery demo."
    )
    parser.add_argument("--run-id", help="unique/retry-stable demo run id")
    args = parser.parse_args()
    return run(_run_id(args.run_id))


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ClientError, RuntimeError, TimeoutError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
