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
import urllib.error
import urllib.request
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
DETECT_FUNCTION = "tablepulse-dev-recon-detect"
OPS_URL = "https://d2vhgkn5awwm03.cloudfront.net/api/ops/traceability"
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


def _recon_window_item(
    store_id: str, ingredient_id: str, window_start: datetime
) -> dict[str, int] | None:
    response = _client("dynamodb").get_item(
        TableName=REALTIME_TABLE,
        Key={
            "PK": {
                "S": f"RECON#STORE#{store_id}#INGREDIENT#{ingredient_id}"
            },
            "SK": {"S": f"WINDOW#{window_start:%Y-%m-%dT%H:%M}"},
        },
        ConsistentRead=True,
    )
    item = response.get("Item")
    if not item:
        return None

    def number(name: str) -> int:
        cell = item.get(name, {})
        return int(cell.get("N", cell.get("S", "0")))

    return {
        "raw_source_count": number("raw_source_count"),
        "accounted_count": number("accounted_count"),
        "max_seen_sequence": number("max_seen_sequence"),
        "last_contiguous_sequence": number("last_contiguous_sequence"),
        "unresolved_gap_count": number("unresolved_gap_count"),
    }


def _wait_for_recon_window(
    store_id: str,
    ingredient_id: str,
    window_start: datetime,
    timeout: int = 720,
) -> dict[str, int]:
    deadline = time.monotonic() + timeout
    last_notice = 0.0
    while time.monotonic() < deadline:
        item = _recon_window_item(store_id, ingredient_id, window_start)
        if item is not None:
            return item
        if time.monotonic() - last_notice >= 30:
            remaining = max(0, int(deadline - time.monotonic()))
            print(
                "  waiting for Flink to close the 5-minute window "
                f"(+5-minute grace; <= {remaining}s)"
            )
            last_notice = time.monotonic()
        time.sleep(5)
    raise TimeoutError("Flink reconciliation window did not become queryable")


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
) -> dict[str, object]:
    s3 = _client("s3")
    marker_key = f"ops/demo_reconciliation/{run_id}.json"
    try:
        marker_response = s3.get_object(Bucket=LAKE_BUCKET, Key=marker_key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") not in {"404", "NoSuchKey"}:
            raise
    else:
        marker = json.loads(marker_response["Body"].read())
        return marker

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
    marker: dict[str, object] = {
        "run_id": run_id,
        "bronze_key": key,
        "event_at": at.isoformat(),
        "window_start": _window(at)[0].isoformat(),
        "event_id": event["event_id"],
        "inventory_sequence": event["data"]["inventory_sequence"],
        "expected_quantity": event["data"]["remaining_quantity"],
    }
    s3.put_object(
        Bucket=LAKE_BUCKET,
        Key=marker_key,
        Body=json.dumps(marker).encode(),
        ContentType="application/json",
    )
    return marker


def _save_marker(run_id: str, marker: dict[str, object]) -> None:
    _client("s3").put_object(
        Bucket=LAKE_BUCKET,
        Key=f"ops/demo_reconciliation/{run_id}.json",
        Body=json.dumps(marker).encode(),
        ContentType="application/json",
    )


def _load_marker(run_id: str) -> dict[str, object] | None:
    try:
        response = _client("s3").get_object(
            Bucket=LAKE_BUCKET,
            Key=f"ops/demo_reconciliation/{run_id}.json",
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey"}:
            return None
        raise
    return json.loads(response["Body"].read())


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


def _invoke_detect(
    run_id: str,
    window_start: datetime,
) -> dict[str, object]:
    payload = {
        "mode": "manual_reconciliation",
        "run_id": run_id,
        "window_start": window_start.isoformat(),
    }
    response = _client("lambda").invoke(
        FunctionName=DETECT_FUNCTION,
        InvocationType="RequestResponse",
        Payload=json.dumps(payload).encode(),
    )
    result = json.loads(response["Payload"].read())
    if response.get("FunctionError"):
        raise RuntimeError(f"Detect Lambda failed: {result}")
    return result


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


def _ops_recovery(run_id: str) -> tuple[dict | None, dict | None]:
    try:
        with urllib.request.urlopen(OPS_URL, timeout=35) as response:
            payload = json.loads(response.read())
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return None, None
    recovery = next(
        (
            row
            for row in payload.get("anomaly_recoveries", [])
            if row.get("run_id") == run_id
        ),
        None,
    )
    timeline = next(
        (
            row
            for row in payload.get("settlement_timeline", [])
            if row.get("run_id") == run_id
        ),
        None,
    )
    return recovery, timeline


def _wait_for_ops_recovery(
    run_id: str, timeout: int = 120
) -> tuple[dict, dict]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        recovery, timeline = _ops_recovery(run_id)
        if (
            recovery
            and timeline
            and recovery.get("outcome") == "resolved"
            and timeline.get("status") == "APPLIED"
        ):
            return recovery, timeline
        time.sleep(5)
    raise TimeoutError(f"Ops traceability did not show resolved run {run_id}")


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
    marker = _load_marker(run_id)
    existing = _ddb_item(store_id, ingredient_id)

    if marker is None:
        now = datetime.now(UTC)
        window_start, window_end = _window(now)
        if existing is None:
            base_sequence = 0
            base_quantity = Decimal(0)
        else:
            base_sequence = int(existing["last_applied_sequence"] or 0)
            base_quantity = Decimal(str(existing["current_quantity_projection"]))
        seed_sequence = base_sequence + 1
        seed_quantity = Decimal(10000) if existing is None else base_quantity
        lost_sequence = seed_sequence + 1
        expected = seed_quantity - Decimal(500)
    else:
        event_at = datetime.fromisoformat(str(marker["event_at"]))
        window_start = datetime.fromisoformat(str(marker["window_start"]))
        window_end = window_start + timedelta(minutes=5)
        seed_sequence = int(marker.get("seed_sequence", 1))
        seed_quantity = Decimal(str(marker.get("seed_quantity", "10000")))
        lost_sequence = int(marker["inventory_sequence"])
        expected = Decimal(str(marker["expected_quantity"]))
        now = event_at

    print("TABLEPULSE RECONCILIATION DEMO")
    print(f"RUN_ID     {run_id}")
    print(f"STORE      {store_id}")
    print(f"INGREDIENT {ingredient_id}")
    print(f"WINDOW     {_iso(window_start)} .. {_iso(window_end)}")
    print("\n[0/5] Sequence preflight")
    print(f"Current state          : {existing or 'EMPTY'}")
    print(f"Seed sequence          : {seed_sequence}")
    print(f"Missing sequence       : {lost_sequence}")
    print(f"Expected after recovery: {expected}")

    if existing is None:
        print("\n[1/5] Publishing seed through normal realtime Kinesis...")
        seed = _event(
            run_id=run_id,
            event_id=seed_id,
            event_type="inventory_received",
            store_id=store_id,
            ingredient_id=ingredient_id,
            sequence=seed_sequence,
            remaining=str(seed_quantity),
            at=now,
        )
        _put_seed(seed, store_id, ingredient_id)
        before = _wait_for_quantity(store_id, ingredient_id, seed_quantity)
    else:
        before = existing
        print("\n[1/5] Existing isolated seed found; publish skipped.")

    if marker is None:
        lost = _event(
            run_id=run_id,
            event_id=lost_id,
            event_type="inventory_consumed",
            store_id=store_id,
            ingredient_id=ingredient_id,
            sequence=lost_sequence,
            remaining=str(expected),
            at=now + timedelta(milliseconds=1),
        )
        print(f"Injecting sequence {lost_sequence} as Bronze-only delivery...")
        marker = _put_bronze_only(lost, run_id, now + timedelta(milliseconds=1))
        marker["seed_sequence"] = seed_sequence
        marker["seed_quantity"] = str(seed_quantity)
        _save_marker(run_id, marker)
    bronze_key = str(marker["bronze_key"])
    bronze_at = datetime.fromisoformat(str(marker["event_at"]))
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

    print("Waiting for the matching Flink reconciliation window...")
    recon_window = _wait_for_recon_window(
        store_id, ingredient_id, window_start
    )
    print(f"Flink window metadata: {json.dumps(recon_window)}")
    if recon_window["max_seen_sequence"] < seed_sequence:
        raise RuntimeError("Flink window does not include the seed sequence")
    before = _ddb_item(store_id, ingredient_id)
    if before is None:
        raise RuntimeError("inventory projection disappeared before reconciliation")
    _print_state("BEFORE RECONCILIATION", expected, before)
    if Decimal(str(before["current_quantity_projection"])) == expected:
        execution_arn = marker.get("execution_arn")
        if execution_arn:
            previous = _client("stepfunctions").describe_execution(
                executionArn=str(execution_arn)
            )
            if previous["status"] == "SUCCEEDED":
                recovery, timeline = _wait_for_ops_recovery(run_id)
                print("STATUS: ALREADY RECONCILED")
                print(f"Execution: {execution_arn}")
                print(f"Ops anomaly outcome: {recovery['outcome']}")
                print(f"Ops settlement status: {timeline['status']}")
                print("REVERIFY: PASS (idempotent retry; no event republished)")
                return 0
        raise RuntimeError("failure injection did not create a mismatch")
    print("STATUS: MISMATCH DETECTED")
    print(f"Athena query: {query_id}")

    print("\n[2/5] Invoking the scheduled Detect Lambda for this exact window...")
    kinesis, iterator = _latest_iterator()
    detect = _invoke_detect(run_id, window_start)
    print(f"Detect result: {json.dumps(detect, ensure_ascii=False)}")
    if detect.get("status") != "FAIL":
        raise RuntimeError(f"Detect did not report FAIL: {detect}")
    failed_key = f"{store_id}/{ingredient_id}"
    if failed_key not in detect.get("failed_keys", []):
        raise RuntimeError(f"Detect did not identify {failed_key}")
    executions = detect.get("settlements_started", [])
    if len(executions) != 1:
        raise RuntimeError(f"Detect started {len(executions)} settlements")
    execution_arn = str(executions[0])
    marker["execution_arn"] = execution_arn
    marker["detect_result"] = detect
    _save_marker(run_id, marker)
    print(f"Execution: {execution_arn}")
    settlement = _wait_settlement(kinesis, iterator, store_id)
    print("Settlement published:")
    print(json.dumps(settlement, indent=2, ensure_ascii=False))

    print("\n[3/5] Waiting for Flink application and ReVerify...")
    execution = _wait_execution(execution_arn)
    after = _wait_for_quantity(store_id, ingredient_id, expected)
    flink = _client("kinesisanalyticsv2").describe_application(
        ApplicationName=FLINK_APPLICATION
    )["ApplicationDetail"]
    print(
        f"Step Functions: {execution['status']} | "
        f"Flink: {flink['ApplicationStatus']} v{flink['ApplicationVersionId']}"
    )

    print("\n[4/5] ReVerify")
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
    if not resolved:
        print("RESULT: RECONCILIATION FAIL")
        return 1

    print("\n[5/5] Ops traceability")
    recovery, timeline = _wait_for_ops_recovery(run_id)
    print(f"Anomaly Tracker outcome : {recovery['outcome']}")
    print(f"Step 1 detect           : {recovery['step1_detect'] is not None}")
    print(f"Step 2 correction       : {recovery['step2_compute_correction'] is not None}")
    print(f"Step 3 apply/reverify   : {recovery['step3_apply'] is not None}")
    print(f"Settlement Timeline     : {timeline['status']}")
    print(f"RESULT: {'RECONCILIATION PASS' if resolved else 'RECONCILIATION FAIL'}")
    return 0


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
