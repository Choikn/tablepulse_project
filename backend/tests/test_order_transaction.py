from __future__ import annotations

import itertools
import json
from decimal import Decimal

from backend.app.events import FileEventPublisher, InMemoryEventPublisher
from backend.app.main import create_app
from fastapi.testclient import TestClient
from restaurant_contract.validator import restaurant_contract


def test_successful_order_commits_inventory_and_emits_contract_events(
    settings, fixed_now
) -> None:
    publisher = InMemoryEventPublisher()
    app = create_app(
        settings,
        lambda: fixed_now,
        publisher,
        _ids(),
    )

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 2}]},
        )
        inventory = client.get("/stores/STORE-001/inventory").json()["items"]

    assert response.status_code == 201
    assert response.json() == {
        "order_id": "ID-001",
        "store_id": "STORE-001",
        "items": [{"menu_id": "MENU-001", "quantity": 2, "unit_price": 9300}],
        "total_amount": 18600,
        "created_at": "2026-08-27T09:00:00+09:00",
        "status": "CONFIRMED",
    }
    quantity_by_ingredient = {
        item["ingredient_id"]: item["quantity"] for item in inventory
    }
    assert quantity_by_ingredient == {
        "ING-001": "12045.5",
        "ING-002": "800",
        "ING-003": "900",
        "ING-004": "980",
    }
    assert [event.event_type for event in publisher.events] == [
        "order_created",
        "inventory_consumed",
        "inventory_consumed",
        "inventory_consumed",
        "inventory_consumed",
    ]
    assert [event.data["ingredient_id"] for event in publisher.events[1:]] == [
        "ING-001",
        "ING-002",
        "ING-003",
        "ING-004",
    ]
    assert all(event.occurred_at == fixed_now for event in publisher.events)
    assert {event.source for event in publisher.events} == {"backend"}
    assert all(restaurant_contract().normalize(event) for event in publisher.events)


def test_file_mode_intentionally_keeps_pre_d7d_header_behavior(
    settings, fixed_now
) -> None:
    app = create_app(settings, lambda: fixed_now, InMemoryEventPublisher(), _ids())
    headers = {"Idempotency-Key": "ignored-in-file-mode"}

    with TestClient(app) as client:
        first = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            headers=headers,
        )
        second = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            headers=headers,
        )

    assert first.status_code == second.status_code == 201
    assert first.json()["order_id"] != second.json()["order_id"]


def test_insufficient_inventory_has_no_partial_mutation_or_events(
    settings, fixed_now, snapshot_path
) -> None:
    _set_snapshot_inventory(snapshot_path, "ING-002", "1")
    publisher = InMemoryEventPublisher()
    app = create_app(settings, lambda: fixed_now, publisher, _ids())
    before = settings.runtime_state_path.read_bytes()

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )

    assert response.status_code == 409
    assert response.json() == {
        "code": "INSUFFICIENT_INVENTORY",
        "message": "order cannot be fulfilled with current inventory",
    }
    assert settings.runtime_state_path.read_bytes() == before
    assert app.state.runtime.store.load().orders == ()
    assert publisher.events == []


def test_reorder_creates_one_pending_purchase_order_after_consumption(
    settings, fixed_now, snapshot_path
) -> None:
    _set_snapshot_inventory(snapshot_path, "ING-001", "10150")
    _set_snapshot_pending_orders(snapshot_path, [])
    publisher = InMemoryEventPublisher()
    app = create_app(settings, lambda: fixed_now, publisher, _ids())

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )
        purchase_orders = client.get("/stores/STORE-001/purchase-orders").json()

    assert response.status_code == 201
    assert [event.event_type for event in publisher.events] == [
        "order_created",
        "inventory_consumed",
        "inventory_consumed",
        "inventory_consumed",
        "inventory_consumed",
        "purchase_order_created",
    ]
    assert {event.source for event in publisher.events} == {"backend"}
    purchase_order = purchase_orders["purchase_orders"][0]
    assert purchase_order == {
        "purchase_order_id": "ID-006",
        "supplier_id": "SUP-001",
        "ingredient_id": "ING-001",
        "ordered_quantity": "40000",
        "unit": "g",
        "ordered_at": "2026-08-27T09:00:00+09:00",
        "expected_at": "2026-08-29T09:00:00+09:00",
        "status": "ORDERED",
        "received_at": None,
    }
    assert (
        purchase_order["purchase_order_id"]
        == publisher.events[-1].data["purchase_order_id"]
    )


def test_existing_ordered_po_blocks_duplicate_auto_reorder(
    settings, fixed_now, snapshot_path
) -> None:
    _set_snapshot_inventory(snapshot_path, "ING-001", "10150")
    publisher = InMemoryEventPublisher()
    app = create_app(settings, lambda: fixed_now, publisher, _ids())

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )
        purchase_orders = client.get("/stores/STORE-001/purchase-orders").json()

    assert response.status_code == 201
    assert len(purchase_orders["purchase_orders"]) == 1
    assert "purchase_order_created" not in [
        event.event_type for event in publisher.events
    ]


def test_file_publisher_writes_contract_jsonl_after_success(
    settings, fixed_now, tmp_path
) -> None:
    event_path = tmp_path / "events.jsonl"
    app = create_app(
        settings,
        lambda: fixed_now,
        FileEventPublisher(event_path),
        _ids(),
    )

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )

    assert response.status_code == 201
    documents = [json.loads(line) for line in event_path.read_text().splitlines()]
    assert [document["event_type"] for document in documents] == [
        "order_created",
        "inventory_consumed",
        "inventory_consumed",
        "inventory_consumed",
        "inventory_consumed",
    ]
    assert documents[1]["data"]["consumed_quantity"] == "150"
    assert {document["source"] for document in documents} == {"backend"}


def test_publisher_failure_keeps_committed_state_and_returns_500(
    settings, fixed_now
) -> None:
    app = create_app(settings, lambda: fixed_now, _FailingPublisher(), _ids())

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )

    assert response.status_code == 500
    assert response.json()["code"] == "EVENT_PUBLISH_FAILED"
    state = app.state.runtime.store.load()
    assert len(state.orders) == 1
    assert state.inventory[0].quantity == Decimal("12195.5")


class _FailingPublisher:
    def publish(self, events) -> None:
        del events
        raise OSError("simulated publisher failure")


def _ids():
    counter = itertools.count(1)
    return lambda: f"ID-{next(counter):03d}"


def _set_snapshot_inventory(path, ingredient_id: str, quantity: str) -> None:
    document = json.loads(path.read_text(encoding="utf-8"))
    for item in document["inventory"]:
        if item["ingredient_id"] == ingredient_id:
            item["quantity"] = quantity
            break
    path.write_text(json.dumps(document), encoding="utf-8")


def _set_snapshot_pending_orders(path, orders) -> None:
    document = json.loads(path.read_text(encoding="utf-8"))
    document["pending_purchase_orders"] = orders
    path.write_text(json.dumps(document), encoding="utf-8")
