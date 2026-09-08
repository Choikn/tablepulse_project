"""GET /api/decision — low-latency decision serving.

This handler reads only the DynamoDB realtime projection and the versioned Gold
baseline rows materialized by the periodic batch.  Athena is intentionally not
available on this execution path.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import boto3

from serving import dynamo
from serving.clients import load_reference
from serving.config import Config
from serving.decision_serving import build_decision_payload

_CFG: Config | None = None
_DDB = None
_S3 = None
_REFERENCE: dict | None = None


def _cfg() -> Config:
    global _CFG
    if _CFG is None:
        _CFG = Config.from_env()
    return _CFG


def _reference(cfg: Config) -> dict:
    global _REFERENCE, _S3
    if _REFERENCE is None:
        if _S3 is None:
            _S3 = boto3.client("s3")
        _REFERENCE = load_reference(_S3, cfg.lake_bucket, cfg.reference_key)
    return _REFERENCE


def _response(status: int, body: dict) -> dict:
    return {
        "statusCode": status,
        "headers": {
            "content-type": "application/json; charset=utf-8",
            "cache-control": "no-store",
        },
        "body": json.dumps(body, ensure_ascii=False, default=str),
    }


def handler(event, context):  # noqa: ANN001, ARG001
    global _DDB
    cfg = _cfg()
    if _DDB is None:
        _DDB = boto3.client("dynamodb")
    query = event.get("queryStringParameters") or {}
    store_id = query.get("store_id") or cfg.store_id
    response = _DDB.query(
        TableName=cfg.realtime_table,
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={":pk": {"S": f"STORE#{store_id}"}},
        ConsistentRead=True,
    )
    items = response.get("Items", [])
    while response.get("LastEvaluatedKey"):
        response = _DDB.query(
            TableName=cfg.realtime_table,
            KeyConditionExpression="PK = :pk",
            ExpressionAttributeValues={":pk": {"S": f"STORE#{store_id}"}},
            ExclusiveStartKey=response["LastEvaluatedKey"],
            ConsistentRead=True,
        )
        items.extend(response.get("Items", []))

    parsed = dynamo.parse_store_items(items)
    reference = _reference(cfg)
    now = datetime.now(UTC)
    return _response(200, build_decision_payload(store_id, parsed, reference, now))
