"""GET /api/dashboard — 점주 대시보드 데이터.

DynamoDB realtime projection(Query PK=STORE#<store_id>) + S3 reference JSON을 읽어
Decision Layer v1 값(품절 위험/발주 추천)을 계산해 내려준다. VPC/PostgreSQL 불필요.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

import boto3

from serving import dynamo
from serving.clients import load_reference
from serving.config import Config
from serving.decision_client import DecisionClientError, read_inventory_risk

_CFG: Config | None = None
_DDB = None
_S3 = None
_REFERENCE: dict | None = None
_REFERENCE_TS = 0.0
_REFERENCE_TTL = 300.0
_LOG = logging.getLogger(__name__)


def _cfg() -> Config:
    global _CFG
    if _CFG is None:
        _CFG = Config.from_env()
    return _CFG


def _reference(cfg: Config) -> dict:
    """reference JSON은 5분 캐시 (Lambda 웜 컨테이너 재사용)."""
    global _REFERENCE, _REFERENCE_TS, _S3
    now = datetime.now(UTC).timestamp()
    if _REFERENCE is None or now - _REFERENCE_TS > _REFERENCE_TTL:
        if _S3 is None:
            _S3 = boto3.client("s3")
        _REFERENCE = load_reference(_S3, cfg.lake_bucket, cfg.reference_key)
        _REFERENCE_TS = now
    return _REFERENCE


def _response(status: int, body: dict) -> dict:
    return {
        "statusCode": status,
        "headers": {
            "content-type": "application/json; charset=utf-8",
            "cache-control": "no-store",
        },
        "body": json.dumps(body, ensure_ascii=False),
    }


def handler(event, context):  # noqa: ANN001, ARG001
    global _DDB
    cfg = _cfg()
    if _DDB is None:
        _DDB = boto3.client("dynamodb")

    resp = _DDB.query(
        TableName=cfg.realtime_table,
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={":pk": {"S": f"STORE#{cfg.store_id}"}},
    )
    items = resp.get("Items", [])
    while "LastEvaluatedKey" in resp:
        resp = _DDB.query(
            TableName=cfg.realtime_table,
            KeyConditionExpression="PK = :pk",
            ExpressionAttributeValues={":pk": {"S": f"STORE#{cfg.store_id}"}},
            ExclusiveStartKey=resp["LastEvaluatedKey"],
        )
        items.extend(resp.get("Items", []))

    parsed = dynamo.parse_store_items(items)
    reference = _reference(cfg)
    now = datetime.now(UTC)
    body = _dashboard_shell(cfg.store_id, parsed, reference, now)
    try:
        decision_result = read_inventory_risk(
            cfg.decision_api_base_url,
            cfg.store_id,
            cfg.decision_api_timeout_seconds,
        )
        body["ingredients"] = _map_decisions(decision_result)
        body["reorder"] = [
            {
                "ingredient_name": item["ingredient_id"],
                "unit": "",
                "recommended_quantity": item["recommended_order_quantity"],
                "recommended_order_at": item["recommended_order_at"],
            }
            for item in body["ingredients"]
            if item.get("recommended_order_quantity") is not None
        ]
        body["decision_status"] = "OK"
    except DecisionClientError as error:
        _LOG.warning("decision API unavailable: %s", error)
        body["decision_status"] = "UNAVAILABLE"
    body["_meta"]["decision_source"] = "TRE-39_BACKEND_API"
    return _response(200, body)


def _dashboard_shell(
    store_id: str, parsed: dict, reference: dict, now: datetime
) -> dict:
    sales = parsed["sales"] or {
        "today_order_count": 0,
        "today_sales_amount": 0,
        "recent_order_count_5m": 0,
        "provisional_updated_at": None,
    }
    menus = [
        {
            "menu_id": m["menu_id"],
            "menu_name": reference.get("menus", {})
            .get(m["menu_id"], {})
            .get("name", m["menu_id"]),
            "quantity_sold": m["today_quantity_sold"],
            "order_count": m["today_order_count"],
            "sales_amount": m["today_sales_amount"],
        }
        for m in parsed["menus"]
        if m["menu_id"]
    ]
    return {
        "store_id": store_id,
        "store_name": reference.get("store", {}).get("name", store_id),
        "generated_at": now.isoformat(),
        "sales": {
            "today_order_count": sales["today_order_count"],
            "today_sales_amount": sales["today_sales_amount"],
            "recent_order_count_5m": sales["recent_order_count_5m"],
            "updated_at": sales["provisional_updated_at"],
        },
        "menus": sorted(menus, key=lambda item: item["sales_amount"], reverse=True),
        "ingredients": [],
        "reorder": [],
        "_meta": {
            "ingredients_settled": sum(
                1 for i in parsed["inventory"] if i["settlement_version"] > 0
            ),
            "ingredients_total": len(parsed["inventory"]),
        },
    }


def _map_decisions(payload: dict) -> list[dict]:
    return [item for item in payload["items"]]
