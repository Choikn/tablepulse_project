"""Restaurant payload mutations for downstream business-quality rejection tests."""

from __future__ import annotations

from app.corruption.common import CorruptionType


def corrupt_restaurant_json(
    document: dict[str, object], corruption_type: CorruptionType
) -> None:
    """Mutate only event payload references or business values, never master data."""
    data = document.get("data")
    if not isinstance(data, dict):
        msg = "canonical restaurant event document must contain object data"
        raise ValueError(msg)
    if corruption_type is CorruptionType.INVALID_MENU_ID:
        _first_order_item(data)["menu_id"] = "MENU-UNKNOWN"
    elif corruption_type is CorruptionType.INVALID_INGREDIENT_ID:
        data["ingredient_id"] = "ING-UNKNOWN"
    elif corruption_type is CorruptionType.NEGATIVE_QUANTITY:
        _negative_quantity(data)
    elif corruption_type is CorruptionType.IMPOSSIBLE_PRICE:
        _first_order_item(data)["unit_price"] = -1
        data["total_amount"] = -1
    else:
        msg = f"not a restaurant corruption: {corruption_type}"
        raise ValueError(msg)


def _negative_quantity(data: dict[str, object]) -> None:
    if "items" in data:
        _first_order_item(data)["quantity"] = -1
        return
    for field_name in ("consumed_quantity", "ordered_quantity", "received_quantity"):
        if field_name in data:
            data[field_name] = "-1"
            return
    msg = "restaurant event has no quantity field to corrupt"
    raise ValueError(msg)


def _first_order_item(data: dict[str, object]) -> dict[str, object]:
    items = data.get("items")
    if not isinstance(items, list) or not items or not isinstance(items[0], dict):
        msg = "order_created event has no item to corrupt"
        raise ValueError(msg)
    return items[0]
