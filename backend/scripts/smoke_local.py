"""Run the deterministic D5 Local Integration flow against a running Backend."""

from __future__ import annotations

import argparse
import json
import sys
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument(
        "--event-log",
        type=Path,
        help=(
            "Optional JSONL path; use the container runtime path for full verification."
        ),
    )
    parser.add_argument("--timeout-seconds", type=float, default=30.0)
    args = parser.parse_args()
    base_url = args.base_url.rstrip("/")

    _wait_until_ready(base_url, args.timeout_seconds)
    availability = _request(base_url, "GET", "/stores/STORE-001/menu-availability")
    menu = next(item for item in availability["menus"] if item["menu_id"] == "MENU-001")
    _require(menu["available"] is True, "MENU-001 must be available")

    before = _inventory_by_ingredient(base_url)
    order = _request(
        base_url,
        "POST",
        "/stores/STORE-001/orders",
        {"items": [{"menu_id": "MENU-001", "quantity": 1}]},
    )
    _require(order["store_id"] == "STORE-001", "order Store scope mismatch")
    after_order = _inventory_by_ingredient(base_url)
    _require(
        _decimal(after_order["ING-001"]["quantity"])
        == _decimal(before["ING-001"]["quantity"]) - 150,
        "ING-001 did not decrease by the MENU-001 BOM quantity",
    )

    purchase_orders = _request(base_url, "GET", "/stores/STORE-001/purchase-orders")[
        "purchase_orders"
    ]
    purchase_order = next(
        item
        for item in purchase_orders
        if item["ingredient_id"] == "ING-001" and item["status"] == "ORDERED"
    )
    receipt = _request(
        base_url,
        "POST",
        f"/stores/STORE-001/purchase-orders/{purchase_order['purchase_order_id']}/receive",
    )
    _require(receipt["status"] == "RECEIVED", "PO must transition to RECEIVED")
    after_receipt = _inventory_by_ingredient(base_url)
    _require(
        _decimal(after_receipt["ING-001"]["quantity"])
        == _decimal(after_order["ING-001"]["quantity"])
        + _decimal(purchase_order["ordered_quantity"]),
        "receipt did not increase ING-001 by the ordered quantity",
    )
    final_purchase_orders = _request(
        base_url, "GET", "/stores/STORE-001/purchase-orders"
    )["purchase_orders"]
    final_purchase_order = next(
        item
        for item in final_purchase_orders
        if item["purchase_order_id"] == purchase_order["purchase_order_id"]
    )
    _require(final_purchase_order["status"] == "RECEIVED", "PO read state mismatch")

    if args.event_log is not None:
        _verify_event_log(
            args.event_log,
            order["order_id"],
            purchase_order["purchase_order_id"],
        )

    print(
        "D5 smoke passed: health, availability, order, reorder, receipt, "
        "and RuntimeState updates verified."
    )


def _wait_until_ready(base_url: str, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            health = _request(base_url, "GET", "/healthz")
        except (HTTPError, URLError, TimeoutError):
            time.sleep(0.25)
            continue
        if health == {
            "status": "ok",
            "runtime_state": "ready",
            "bootstrap_source": "snapshot",
        }:
            return
        time.sleep(0.25)
    raise RuntimeError(f"Backend did not become healthy within {timeout_seconds}s")


def _request(
    base_url: str, method: str, path: str, payload: dict[str, object] | None = None
) -> dict[str, object]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    request = Request(
        f"{base_url}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    with urlopen(request, timeout=5) as response:
        if not 200 <= response.status < 300:
            raise RuntimeError(f"{method} {path} returned HTTP {response.status}")
        document = json.loads(response.read())
    if not isinstance(document, dict):
        raise RuntimeError(f"{method} {path} returned a non-object JSON response")
    return document


def _inventory_by_ingredient(base_url: str) -> dict[str, dict[str, str]]:
    document = _request(base_url, "GET", "/stores/STORE-001/inventory")
    items = document["items"]
    if not isinstance(items, list):
        raise RuntimeError("inventory items must be a list")
    return {
        item["ingredient_id"]: item
        for item in items
        if isinstance(item, dict) and isinstance(item.get("ingredient_id"), str)
    }


def _verify_event_log(
    event_log: Path, order_id: object, purchase_order_id: object
) -> None:
    documents = [json.loads(line) for line in event_log.read_text().splitlines()]
    event_types = [item["event_type"] for item in documents]
    for event_type in (
        "order_created",
        "inventory_consumed",
        "purchase_order_created",
        "inventory_received",
    ):
        _require(event_type in event_types, f"missing {event_type} in event JSONL")
    _require(
        any(
            item["event_type"] == "order_created"
            and item["data"]["store_id"] == "STORE-001"
            and item["data"]["order_id"] == order_id
            for item in documents
        ),
        "order_created linkage mismatch",
    )
    _require(
        any(
            item["event_type"] == "purchase_order_created"
            and item["data"]["purchase_order_id"] == purchase_order_id
            for item in documents
        ),
        "purchase_order_created linkage mismatch",
    )
    _require(
        any(
            item["event_type"] == "inventory_received"
            and item["data"]["purchase_order_id"] == purchase_order_id
            for item in documents
        ),
        "inventory_received linkage mismatch",
    )


def _decimal(value: object) -> Decimal:
    if not isinstance(value, str):
        raise RuntimeError("expected canonical decimal string")
    try:
        return Decimal(value)
    except InvalidOperation as error:
        raise RuntimeError("expected canonical decimal string") from error


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"D5 smoke failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
