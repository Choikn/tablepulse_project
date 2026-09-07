"""Run the guarded dev/demo replenishment flow through the Backend API."""

from __future__ import annotations

import argparse
import json
import os
import urllib.error
import urllib.request
from typing import Any
from uuid import uuid4


def _request(
    base_url: str, method: str, path: str, body: dict[str, Any]
) -> dict[str, Any]:
    request = urllib.request.Request(
        f"{base_url.rstrip('/')}{path}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"{method} {path} failed ({error.code}): {detail}"
        ) from error


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("replenish",))
    parser.add_argument("--base-url", default=os.getenv("DEMO_BACKEND_URL"))
    parser.add_argument("--store-id", default="STORE-001")
    parser.add_argument("--demo-run-id", default=f"demo-{uuid4()}")
    parser.add_argument(
        "--ingredient",
        action="append",
        nargs=2,
        metavar=("INGREDIENT_ID", "QUANTITY"),
        default=[("ING-001", "1000"), ("ING-002", "1000"), ("ING-003", "1000")],
    )
    args = parser.parse_args()
    if not args.base_url:
        parser.error("--base-url or DEMO_BACKEND_URL is required")
    current_orders = _request(
        args.base_url, "GET", f"/stores/{args.store_id}/purchase-orders", {}
    )["purchase_orders"]
    pending = {
        item["ingredient_id"]: item
        for item in current_orders
        if item["status"] == "ORDERED"
    }
    requested_items = [
        (ingredient_id, quantity)
        for ingredient_id, quantity in args.ingredient
        if ingredient_id not in pending
    ]
    replenishment = _request(
        args.base_url,
        "POST",
        f"/internal/demo/stores/{args.store_id}/purchase-orders",
        {
            "demo_run_id": args.demo_run_id,
            "items": [
                {"ingredient_id": ingredient_id, "quantity": quantity}
                for ingredient_id, quantity in requested_items
            ],
        },
    ) if requested_items else {"purchase_orders": []}
    purchase_orders = {
        item["ingredient_id"]: item for item in replenishment["purchase_orders"]
    }
    purchase_orders.update(
        {
            ingredient_id: pending[ingredient_id]
            for ingredient_id, _ in args.ingredient
            if ingredient_id in pending
        }
    )
    receipts = []
    for purchase_order in purchase_orders.values():
        if purchase_order["status"] != "ORDERED":
            continue
        receipts.append(
            _request(
                args.base_url,
                "POST",
                f"/stores/{args.store_id}/purchase-orders/"
                f"{purchase_order['purchase_order_id']}/receive",
                {},
            )
        )
    print(
        json.dumps(
            {"purchase_orders": replenishment, "receipts": receipts}, indent=2
        )
    )


if __name__ == "__main__":
    main()
