"""Read bounded serving-state details for the Ops architecture view."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo


def _string(item: dict, name: str) -> str | None:
    value = item.get(name)
    return value.get("S") if isinstance(value, dict) else None


def _number(item: dict, name: str) -> int | float | None:
    value = item.get(name)
    if not isinstance(value, dict) or "N" not in value:
        return None
    number = Decimal(value["N"])
    return int(number) if number == number.to_integral_value() else float(number)


def _current_business_day(now: datetime) -> str:
    return now.astimezone(ZoneInfo("Asia/Seoul")).date().isoformat()


def _business_day(item: dict) -> str | None:
    explicit = _string(item, "business_day")
    if explicit:
        return explicit
    updated_at = _string(item, "provisional_updated_at")
    if not updated_at:
        return None
    try:
        return (
            datetime.fromisoformat(updated_at.replace("Z", "+00:00"))
            .astimezone(ZoneInfo("Asia/Seoul"))
            .date()
            .isoformat()
        )
    except ValueError:
        return None


def _inventory(item: dict, reference: dict) -> dict:
    ingredient_id = _string(item, "ingredient_id") or ""
    metadata = reference.get("ingredients", {}).get(ingredient_id, {})
    return {
        "ingredient_id": ingredient_id,
        "ingredient_name": metadata.get("name", ingredient_id),
        "unit": _string(item, "unit") or metadata.get("unit", ""),
        "current_quantity_projection": _number(
            item, "current_quantity_projection"
        ),
        "last_applied_sequence": _number(item, "last_applied_sequence"),
        "settled_sequence": _number(item, "settled_sequence"),
        "settled_quantity": _number(item, "settled_quantity"),
        "settlement_version": _number(item, "settlement_version"),
        "quantity_basis": _string(item, "quantity_basis"),
        "last_receipt_at": _string(item, "last_receipt_at"),
        "provisional_updated_at": _string(item, "provisional_updated_at"),
    }


def _sales(item: dict | None, today: str) -> dict:
    item = item or {}
    business_day = _business_day(item)
    return {
        "business_day": business_day,
        "is_current_business_day": business_day == today,
        "today_order_count": _number(item, "today_order_count"),
        "today_sales_amount": _number(item, "today_sales_amount"),
        "recent_order_count_5m": _number(item, "recent_order_count_5m"),
        "provisional_updated_at": _string(item, "provisional_updated_at"),
    }


def _menu(item: dict | None, menu_id: str, today: str) -> dict:
    item = item or {}
    business_day = _business_day(item)
    return {
        "menu_id": _string(item, "menu_id") or menu_id,
        "business_day": business_day,
        "is_current_business_day": business_day == today,
        "today_quantity_sold": _number(item, "today_quantity_sold"),
        "today_order_count": _number(item, "today_order_count"),
        "today_sales_amount": _number(item, "today_sales_amount"),
        "provisional_updated_at": _string(item, "provisional_updated_at"),
    }


def load_serving_state(
    ddb,
    table_name: str,
    store_id: str,
    *,
    reference: dict | None = None,
    menu_id: str = "MENU-001",
    now: datetime | None = None,
) -> dict:
    """Query a store's inventory and fetch fixed sales/menu summary keys."""
    observed_at = now or datetime.now(UTC)
    pk = {"S": f"STORE#{store_id}"}
    inventory_items: list[dict] = []
    query = ddb.query(
        TableName=table_name,
        KeyConditionExpression="PK = :pk AND begins_with(SK, :prefix)",
        ExpressionAttributeValues={
            ":pk": pk,
            ":prefix": {"S": "INGREDIENT#"},
        },
        ConsistentRead=True,
    )
    inventory_items.extend(query.get("Items", []))
    while query.get("LastEvaluatedKey"):
        query = ddb.query(
            TableName=table_name,
            KeyConditionExpression="PK = :pk AND begins_with(SK, :prefix)",
            ExpressionAttributeValues={
                ":pk": pk,
                ":prefix": {"S": "INGREDIENT#"},
            },
            ConsistentRead=True,
            ExclusiveStartKey=query["LastEvaluatedKey"],
        )
        inventory_items.extend(query.get("Items", []))

    response = ddb.batch_get_item(
        RequestItems={
            table_name: {
                "ConsistentRead": True,
                "Keys": [
                    {"PK": pk, "SK": {"S": "SALES"}},
                    {"PK": pk, "SK": {"S": f"MENU#{menu_id}"}},
                ],
            }
        }
    )
    items = response.get("Responses", {}).get(table_name, [])
    by_sk = {_string(item, "SK"): item for item in items}
    today = _current_business_day(observed_at)
    inventory = [
        _inventory(item, reference or {})
        for item in sorted(
            inventory_items,
            key=lambda item: _string(item, "ingredient_id") or "",
        )
    ]
    return {
        "status": "healthy" if inventory or items else "unknown",
        "store_id": store_id,
        "observed_at": observed_at.astimezone(UTC).isoformat(),
        "inventory_count": len(inventory),
        "inventory": inventory,
        "sales": _sales(by_sk.get("SALES"), today),
        "menu": _menu(by_sk.get(f"MENU#{menu_id}"), menu_id, today),
    }
