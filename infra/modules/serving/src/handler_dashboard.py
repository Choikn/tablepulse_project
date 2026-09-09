"""GET /api/dashboard — 점주 대시보드 데이터.

DynamoDB realtime projection(Query PK=STORE#<store_id>) + S3 reference JSON을 읽어
Decision Layer v1 값(품절 위험/발주 추천)을 계산한다. PO 상태는 private Backend에서
함께 읽어 하나의 응답으로 반환하므로 프론트엔드가 중간 상태를 렌더링하지 않는다.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import boto3

from serving import dynamo
from serving.backend_client import BackendApiError, get_purchase_orders
from serving.clients import load_reference
from serving.config import Config
from serving.decision_serving import build_decision_payload

_CFG: Config | None = None
_DDB = None
_S3 = None
_REFERENCE: dict | None = None
_REFERENCE_TS = 0.0
_REFERENCE_TTL = 300.0
_LOG = logging.getLogger(__name__)


def _business_day_from_timestamp(value: str | None) -> str | None:
    if not value:
        return None
    try:
        return (
            datetime.fromisoformat(value.replace("Z", "+00:00"))
            .astimezone(ZoneInfo("Asia/Seoul"))
            .date()
            .isoformat()
        )
    except (TypeError, ValueError):
        return None


def _is_fresh(value: str | None, now: datetime, max_age_seconds: int) -> bool:
    if not value:
        return False
    try:
        updated = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return False
    age = (now - updated).total_seconds()
    return 0 <= age <= max_age_seconds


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
    decision = build_decision_payload(cfg.store_id, parsed, reference, now)
    body["ingredients"] = decision["items"]
    body["reorder"] = [
        {
            "ingredient_id": item["ingredient_id"],
            "ingredient_name": item.get("ingredient_name", item["ingredient_id"]),
            "unit": item.get("unit", ""),
            "recommended_quantity": item.get("recommended_quantity"),
            "recommended_order_at": item.get("recommended_order_at"),
        }
        for item in body["ingredients"]
        if item.get("recommended_quantity") is not None
    ]
    reorder_ingredient_ids = tuple(
        item["ingredient_id"] for item in body["reorder"] if item["ingredient_id"]
    )
    try:
        purchase_orders = (
            get_purchase_orders(
                cfg.decision_api_base_url,
                cfg.store_id,
                reorder_ingredient_ids,
                timeout=min(cfg.decision_api_timeout_seconds, 12),
            )
            if reorder_ingredient_ids
            else []
        )
    except BackendApiError as exc:
        _LOG.exception("dashboard purchase-order lookup failed")
        return _response(
            exc.status_code,
            {
                "detail": "purchase-order state is unavailable",
                "code": "PO_STATE_UNAVAILABLE",
            },
        )
    # Return one latest PO per reorder ingredient, including RECEIVED status.
    body["purchase_orders"] = purchase_orders
    body["decision_status"] = "OK"
    body["_meta"]["decision_source"] = "TRE-39_DECISION_CORE"
    return _response(200, body)


def _dashboard_shell(
    store_id: str, parsed: dict, reference: dict, now: datetime
) -> dict:
    today = now.astimezone(ZoneInfo("Asia/Seoul")).date().isoformat()
    sales = parsed["sales"] or {
        "today_order_count": 0,
        "today_sales_amount": 0,
        "recent_order_count_5m": 0,
        "business_day": None,
        "provisional_updated_at": None,
    }
    sales_day = sales.get("business_day") or _business_day_from_timestamp(
        sales.get("provisional_updated_at")
    )
    sales["business_day"] = sales_day
    if sales_day != today:
        sales = {
            **sales,
            "today_order_count": 0,
            "today_sales_amount": 0,
            "recent_order_count_5m": 0,
            "provisional_updated_at": None,
        }
    elif not _is_fresh(sales.get("provisional_updated_at"), now, 300):
        # recent_order_count_5m is event-driven in Flink. Without a new order,
        # no projection write occurs, so an old non-zero value must not be shown
        # as a current five-minute count.
        sales = {**sales, "recent_order_count_5m": 0}
    menus = [
        {
            "menu_id": m["menu_id"],
            "menu_name": reference.get("menus", {})
            .get(m["menu_id"], {})
            .get("name", m["menu_id"]),
            "quantity_sold": m["today_quantity_sold"]
            if m.get("business_day") == today
            else 0,
            "order_count": m["today_order_count"]
            if m.get("business_day") == today
            else 0,
            "sales_amount": m["today_sales_amount"]
            if m.get("business_day") == today
            else 0,
            "business_day": m.get("business_day"),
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
            "business_day": sales.get("business_day"),
            "updated_at": sales["provisional_updated_at"],
        },
        "menus": sorted(menus, key=lambda item: item["sales_amount"], reverse=True),
        "ingredients": [],
        "reorder": [],
        "purchase_orders": [],
        "_meta": {
            "ingredients_settled": sum(
                1 for i in parsed["inventory"] if i["settlement_version"] > 0
            ),
            "ingredients_total": len(parsed["inventory"]),
        },
    }
