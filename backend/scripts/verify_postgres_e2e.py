"""Verify the Docker Compose PostgreSQL operational stack end to end.

Run this after ``docker compose up --build -d``.  It deliberately uses only
the public HTTP API plus read-only PostgreSQL checks; it does not implement
business behavior outside the Backend.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from decimal import Decimal
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

import psycopg


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument(
        "--database-url",
        default=os.getenv(
            "DATABASE_URL",
            "postgresql://restaurant:restaurant@localhost:5432/restaurant",
        ),
    )
    parser.add_argument("--timeout-seconds", type=float, default=30.0)
    parser.add_argument(
        "--skip-restarts",
        action="store_true",
        help="Do not restart Backend and PostgreSQL after the transaction checks.",
    )
    parser.add_argument(
        "--skip-worker-recovery",
        action="store_true",
        help="Do not stop/start the worker around a pending outbox event.",
    )
    args = parser.parse_args()
    base_url = args.base_url.rstrip("/")

    _wait_ready(base_url, args.timeout_seconds)
    _require(_bootstrap_marker(args.database_url), "bootstrap marker is missing")
    before = _inventory(base_url)
    _reconcile(args.database_url)

    key = f"d7g-{uuid4()}"
    order = _request(
        base_url,
        "POST",
        "/stores/STORE-001/orders",
        {"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        {"Idempotency-Key": key},
    )
    replay = _request(
        base_url,
        "POST",
        "/stores/STORE-001/orders",
        {"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        {"Idempotency-Key": key},
    )
    _require(order == replay, "Idempotency replay response differs")
    after_order = _inventory(base_url)
    _require(
        _decimal(after_order["ING-001"]["quantity"])
        == _decimal(before["ING-001"]["quantity"]) - Decimal("150"),
        "order did not consume the expected ING-001 BOM quantity exactly once",
    )
    _wait_outbox_published(args.database_url, order["order_id"], args.timeout_seconds)
    _require_event_log_contains(order["order_id"])

    purchase_order = _ordered_purchase_order(base_url)
    receipt = _request(
        base_url,
        "POST",
        f"/stores/STORE-001/purchase-orders/{purchase_order['purchase_order_id']}/receive",
    )
    _require(receipt["status"] == "RECEIVED", "receipt did not transition PO")
    after_receipt = _inventory(base_url)
    _require(
        _decimal(after_receipt[purchase_order["ingredient_id"]]["quantity"])
        == _decimal(after_order[purchase_order["ingredient_id"]]["quantity"])
        + _decimal(purchase_order["ordered_quantity"]),
        "receipt did not increase inventory by the PO quantity",
    )
    _wait_outbox_published(
        args.database_url, purchase_order["purchase_order_id"], args.timeout_seconds
    )
    _require_event_log_contains(purchase_order["purchase_order_id"])
    _reconcile(args.database_url)

    if not args.skip_worker_recovery:
        _verify_pending_worker_recovery(
            base_url, args.database_url, args.timeout_seconds
        )
    if not args.skip_restarts:
        _verify_restart_recovery(
            base_url,
            args.database_url,
            _inventory(base_url),
            order["order_id"],
            purchase_order["purchase_order_id"],
            args.timeout_seconds,
        )
    print("D7-G PostgreSQL Compose E2E passed")


def _verify_pending_worker_recovery(
    base_url: str, database_url: str, timeout_seconds: float
) -> None:
    _compose("stop", "outbox-worker")
    key = f"d7g-pending-{uuid4()}"
    order = _request(
        base_url,
        "POST",
        "/stores/STORE-001/orders",
        {"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        {"Idempotency-Key": key},
    )
    _require(
        _pending_outbox_count(database_url, order["order_id"]) > 0,
        "expected pending outbox rows",
    )
    _compose("start", "outbox-worker")
    _wait_outbox_published(database_url, order["order_id"], timeout_seconds)
    _require_event_log_contains(order["order_id"])


def _verify_restart_recovery(
    base_url: str,
    database_url: str,
    expected_inventory: dict[str, dict[str, object]],
    order_id: object,
    purchase_order_id: object,
    timeout_seconds: float,
) -> None:
    _compose("restart", "backend")
    _wait_ready(base_url, timeout_seconds)
    _require(
        _inventory(base_url) == expected_inventory,
        "Backend restart changed inventory",
    )
    _require(_order_exists(database_url, order_id), "Backend restart lost order")
    _require(
        _purchase_order_received(database_url, purchase_order_id),
        "Backend restart lost receipt",
    )
    _require(_bootstrap_marker(database_url), "Backend restart reapplied bootstrap")

    _compose("restart", "postgres")
    _wait_ready(base_url, timeout_seconds)
    _wait_database_ready(database_url, timeout_seconds)
    _require(
        _inventory(base_url) == expected_inventory,
        "PostgreSQL restart changed inventory",
    )
    _require(_order_exists(database_url, order_id), "PostgreSQL restart lost order")
    _require(
        _purchase_order_received(database_url, purchase_order_id),
        "PostgreSQL restart lost receipt",
    )
    _require(
        _bootstrap_marker(database_url),
        "PostgreSQL restart lost bootstrap marker",
    )
    _reconcile(database_url)


def _wait_ready(base_url: str, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            health = _request(base_url, "GET", "/healthz")
        except (HTTPError, URLError, OSError, TimeoutError):
            time.sleep(0.25)
            continue
        if health == {
            "status": "ok",
            "runtime_state": "ready",
            "bootstrap_source": "postgres",
        }:
            return
        time.sleep(0.25)
    raise RuntimeError(f"Backend did not become ready within {timeout_seconds}s")


def _request(
    base_url: str,
    method: str,
    path: str,
    payload: dict[str, object] | None = None,
    headers: dict[str, str] | None = None,
) -> dict[str, object]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    request_headers = dict(headers or {})
    if data is not None:
        request_headers["Content-Type"] = "application/json"
    request = Request(
        f"{base_url}{path}", data=data, method=method, headers=request_headers
    )
    with urlopen(request, timeout=5) as response:
        if not 200 <= response.status < 300:
            raise RuntimeError(f"{method} {path} returned HTTP {response.status}")
        document = json.loads(response.read())
    if not isinstance(document, dict):
        raise RuntimeError(f"{method} {path} did not return an object")
    return document


def _inventory(base_url: str) -> dict[str, dict[str, object]]:
    document = _request(base_url, "GET", "/stores/STORE-001/inventory")
    items = document.get("items")
    if not isinstance(items, list):
        raise RuntimeError("inventory response items must be a list")
    return {
        item["ingredient_id"]: item
        for item in items
        if isinstance(item, dict) and isinstance(item.get("ingredient_id"), str)
    }


def _ordered_purchase_order(base_url: str) -> dict[str, object]:
    document = _request(base_url, "GET", "/stores/STORE-001/purchase-orders")
    purchase_orders = document.get("purchase_orders")
    if not isinstance(purchase_orders, list):
        raise RuntimeError("purchase_orders response must be a list")
    try:
        return next(item for item in purchase_orders if item.get("status") == "ORDERED")
    except StopIteration as error:
        raise RuntimeError("order did not create an ORDERED purchase order") from error


def _connect(database_url: str) -> psycopg.Connection[tuple[object, ...]]:
    return psycopg.connect(database_url.replace("+psycopg", ""))


def _bootstrap_marker(database_url: str) -> bool:
    with _connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT 1 FROM bootstrap_metadata WHERE bootstrap_key = %s",
            ("historical_snapshot_v1",),
        )
        return cursor.fetchone() is not None


def _reconcile(database_url: str) -> None:
    with _connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT inventory.store_id, inventory.ingredient_id
            FROM inventory
            LEFT JOIN inventory_movements
              ON inventory_movements.store_id = inventory.store_id
             AND inventory_movements.ingredient_id = inventory.ingredient_id
            GROUP BY inventory.store_id, inventory.ingredient_id, inventory.quantity
            HAVING COALESCE(SUM(inventory_movements.quantity_delta), 0)
                <> inventory.quantity
            """
        )
        mismatches = cursor.fetchall()
    _require(not mismatches, f"inventory reconciliation mismatch: {mismatches}")


def _wait_database_ready(database_url: str, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            with _connect(database_url) as connection, connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()
            return
        except psycopg.OperationalError:
            time.sleep(0.25)
    raise RuntimeError(f"PostgreSQL did not become ready within {timeout_seconds}s")


def _pending_outbox_count(database_url: str, aggregate_id: object) -> int:
    with _connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute(
            (
                "SELECT count(*) FROM outbox_events "
                "WHERE aggregate_id = %s AND published_at IS NULL"
            ),
            (str(aggregate_id),),
        )
        result = cursor.fetchone()
    return int(result[0]) if result else 0


def _wait_outbox_published(
    database_url: str, aggregate_id: object, timeout_seconds: float
) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        with _connect(database_url) as connection, connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT count(*), count(*) FILTER (WHERE published_at IS NOT NULL)
                FROM outbox_events WHERE aggregate_id = %s
                """,
                (str(aggregate_id),),
            )
            row = cursor.fetchone()
        if row is not None and int(row[0]) > 0 and int(row[0]) == int(row[1]):
            return
        time.sleep(0.25)
    raise RuntimeError(f"outbox events for {aggregate_id} were not published")


def _order_exists(database_url: str, order_id: object) -> bool:
    return _exists(database_url, "orders", "order_id", order_id)


def _purchase_order_received(database_url: str, purchase_order_id: object) -> bool:
    with _connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute(
            (
                "SELECT 1 FROM purchase_orders "
                "WHERE purchase_order_id = %s AND status = 'RECEIVED'"
            ),
            (str(purchase_order_id),),
        )
        return cursor.fetchone() is not None


def _exists(database_url: str, table: str, column: str, value: object) -> bool:
    with _connect(database_url) as connection, connection.cursor() as cursor:
        cursor.execute(f"SELECT 1 FROM {table} WHERE {column} = %s", (str(value),))
        return cursor.fetchone() is not None


def _require_event_log_contains(aggregate_id: object) -> None:
    command = [
        "docker",
        "compose",
        "exec",
        "-T",
        "outbox-worker",
        "python",
        "-c",
        (
            "import pathlib, sys; "
            "path = pathlib.Path('/runtime/events/events.jsonl'); "
            "sys.exit(0 if path.exists() and "
            f"{str(aggregate_id)!r} in path.read_text(encoding='utf-8') else 1)"
        ),
    ]
    completed = subprocess.run(command, check=False, capture_output=True, text=True)
    _require(completed.returncode == 0, "published JSONL did not contain aggregate")


def _compose(*arguments: str) -> None:
    subprocess.run(["docker", "compose", *arguments], check=True)


def _decimal(value: object) -> Decimal:
    if not isinstance(value, str):
        raise RuntimeError("expected decimal string")
    return Decimal(value)


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"D7-G PostgreSQL Compose E2E failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
