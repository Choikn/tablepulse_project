from __future__ import annotations

import itertools
import json
from decimal import Decimal
from pathlib import Path

import pytest
from backend.app.events import FileEventPublisher, InMemoryEventPublisher
from backend.app.main import create_app
from fastapi.testclient import TestClient
from restaurant_contract.validator import restaurant_contract


def test_manual_receipt_commits_state_and_emits_contract_event(
    settings, fixed_now
) -> None:
    publisher = InMemoryEventPublisher()
    app = create_app(settings, lambda: fixed_now, publisher, _ids())

    with TestClient(app) as client:
        response = client.post("/stores/STORE-001/purchase-orders/PO-001/receive")
        purchase_orders = client.get("/stores/STORE-001/purchase-orders").json()
        inventory = client.get("/stores/STORE-001/inventory").json()["items"]

    assert response.status_code == 200
    assert response.json() == {
        "purchase_order_id": "PO-001",
        "store_id": "STORE-001",
        "status": "RECEIVED",
        "received_quantity": "5000",
        "received_at": "2026-08-27T09:00:00+09:00",
        "remaining_quantity": "17345.5",
    }
    assert purchase_orders["purchase_orders"][0]["status"] == "RECEIVED"
    assert purchase_orders["purchase_orders"][0]["received_at"] == (
        "2026-08-27T09:00:00+09:00"
    )
    assert inventory[0]["quantity"] == "17345.5"
    assert [event.event_type for event in publisher.events] == ["inventory_received"]
    event = publisher.events[0]
    assert event.source == "backend"
    assert event.occurred_at == fixed_now
    assert event.data["remaining_quantity"] == Decimal("17345.5")
    assert restaurant_contract().normalize(event)


def test_duplicate_receipt_has_no_state_or_event_change(settings, fixed_now) -> None:
    publisher = InMemoryEventPublisher()
    app = create_app(settings, lambda: fixed_now, publisher, _ids())

    with TestClient(app) as client:
        assert (
            client.post("/stores/STORE-001/purchase-orders/PO-001/receive").status_code
            == 200
        )
        before = settings.runtime_state_path.read_bytes()
        response = client.post("/stores/STORE-001/purchase-orders/PO-001/receive")

    assert response.status_code == 409
    assert response.json()["code"] == "PURCHASE_ORDER_ALREADY_RECEIVED"
    assert settings.runtime_state_path.read_bytes() == before
    assert len(publisher.events) == 1


def test_cross_store_purchase_order_is_hidden_as_not_found(
    settings, fixed_now, snapshot_path
) -> None:
    _add_store_two_inventory(snapshot_path)
    app = create_app(settings, lambda: fixed_now, InMemoryEventPublisher(), _ids())

    with TestClient(app) as client:
        response = client.post("/stores/STORE-002/purchase-orders/PO-001/receive")

    assert response.status_code == 404
    assert response.json()["code"] == "PURCHASE_ORDER_NOT_FOUND"
    state = app.state.runtime.store.load()
    purchase_order = next(
        item for item in state.purchase_orders if item.purchase_order_id == "PO-001"
    )
    assert purchase_order.status.value == "ORDERED"


def test_receipt_file_publisher_writes_one_jsonl_event(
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
        response = client.post("/stores/STORE-001/purchase-orders/PO-001/receive")

    assert response.status_code == 200
    [document] = [json.loads(line) for line in event_path.read_text().splitlines()]
    assert document["event_type"] == "inventory_received"
    assert document["source"] == "backend"
    assert document["data"]["purchase_order_id"] == "PO-001"


def test_receipt_publisher_failure_keeps_committed_state(settings, fixed_now) -> None:
    app = create_app(settings, lambda: fixed_now, _FailingPublisher(), _ids())

    with TestClient(app) as client:
        response = client.post("/stores/STORE-001/purchase-orders/PO-001/receive")

    assert response.status_code == 500
    assert response.json()["code"] == "EVENT_PUBLISH_FAILED"
    state = app.state.runtime.store.load()
    purchase_order = next(
        item for item in state.purchase_orders if item.purchase_order_id == "PO-001"
    )
    assert purchase_order.status.value == "RECEIVED"
    assert purchase_order.received_at == fixed_now
    assert state.inventory[0].quantity == Decimal("17345.5")


def test_order_and_receipt_persist_across_restarts(
    settings, fixed_now, snapshot_path
) -> None:
    _set_snapshot_inventory(snapshot_path, "ING-001", "10150")
    _set_snapshot_pending_orders(snapshot_path, [])
    publisher = InMemoryEventPublisher()
    first_app = create_app(settings, lambda: fixed_now, publisher, _ids())

    with TestClient(first_app) as client:
        assert (
            client.post(
                "/stores/STORE-001/orders",
                json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            ).status_code
            == 201
        )

    restarted_app = create_app(settings, lambda: fixed_now, publisher, _ids())
    restarted_state = restarted_app.state.runtime.store.load()
    assert len(restarted_state.orders) == 1
    [purchase_order] = restarted_state.purchase_orders
    assert purchase_order.status.value == "ORDERED"
    assert purchase_order.ingredient_id == "ING-001"

    with TestClient(restarted_app) as client:
        assert (
            client.post(
                f"/stores/STORE-001/purchase-orders/{purchase_order.purchase_order_id}/receive"
            ).status_code
            == 200
        )

    final_app = create_app(settings, lambda: fixed_now, publisher, _ids())
    final_state = final_app.state.runtime.store.load()
    [received_order] = final_state.purchase_orders
    assert len(final_state.orders) == 1
    assert received_order.status.value == "RECEIVED"
    assert received_order.received_at == fixed_now
    assert next(
        item
        for item in final_state.inventory
        if item.store_id == "STORE-001" and item.ingredient_id == "ING-001"
    ).quantity == Decimal("50000")


def test_failed_atomic_replace_keeps_runtime_state_intact(
    settings, fixed_now, monkeypatch
) -> None:
    app = create_app(settings, lambda: fixed_now, InMemoryEventPublisher(), _ids())
    store = app.state.runtime.store
    before = settings.runtime_state_path.read_bytes()

    def fail_replace(self: Path, target: Path) -> Path:
        del self, target
        raise OSError("simulated atomic replace failure")

    monkeypatch.setattr(Path, "replace", fail_replace)
    with pytest.raises(OSError, match="simulated atomic replace failure"):
        store.save(store.load())

    assert settings.runtime_state_path.read_bytes() == before
    assert not settings.runtime_state_path.with_suffix(".json.tmp").exists()


class _FailingPublisher:
    def publish(self, events: object) -> None:
        del events
        raise OSError("simulated publisher failure")


def _ids():
    counter = itertools.count(1)
    return lambda: f"ID-{next(counter):03d}"


def _set_snapshot_inventory(path: Path, ingredient_id: str, quantity: str) -> None:
    document = json.loads(path.read_text(encoding="utf-8"))
    for item in document["inventory"]:
        if item["ingredient_id"] == ingredient_id:
            item["quantity"] = quantity
            break
    path.write_text(json.dumps(document), encoding="utf-8")


def _set_snapshot_pending_orders(path: Path, orders: list[object]) -> None:
    document = json.loads(path.read_text(encoding="utf-8"))
    document["pending_purchase_orders"] = orders
    path.write_text(json.dumps(document), encoding="utf-8")


def _add_store_two_inventory(path: Path) -> None:
    document = json.loads(path.read_text(encoding="utf-8"))
    document["inventory"].append(
        {
            "store_id": "STORE-002",
            "ingredient_id": "ING-001",
            "quantity": "100",
            "unit": "g",
            "version": 0,
        }
    )
    path.write_text(json.dumps(document), encoding="utf-8")
