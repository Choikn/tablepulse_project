"""D7-C–E PostgreSQL transaction, idempotency, and outbox tests."""

from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from threading import Barrier

import pytest
from backend.app.db_models import (
    IdempotencyRequestRecord,
    InventoryMovementRecord,
    InventoryRecord,
    OrderItemRecord,
    OrderRecord,
    OutboxEventRecord,
    PurchaseOrderRecord,
)
from backend.app.events import InMemoryEventPublisher
from backend.app.main import BackendSettings, PersistenceBackend, create_app
from backend.app.master_data import load_master_data
from backend.app.postgres_bootstrap import bootstrap_postgres_from_snapshot
from backend.app.service import OperationalApiError
from backend.app.snapshot import (
    HistoricalSnapshot,
    SnapshotInventory,
    load_historical_snapshot,
)
from backend.app.state import PurchaseOrderStatus
from fastapi.testclient import TestClient
from restaurant_contract.event import EventEnvelope
from restaurant_contract.validator import restaurant_contract
from sqlalchemy import delete, func, select

pytestmark = pytest.mark.postgres

_ENVELOPE_FIELDS = {
    "schema_version",
    "event_id",
    "event_type",
    "domain",
    "source",
    "occurred_at",
    "run_id",
    "data",
}


def test_postgres_order_commits_inventory_movements_and_reorder(
    postgres_session_factory, settings, fixed_now
) -> None:
    snapshot = _snapshot_for_order(settings, ing_001_quantity=Decimal("10150"))
    app = _bootstrap_app(
        postgres_session_factory,
        settings,
        fixed_now,
        snapshot,
        _id_factory("ORDER-001", "PO-001"),
    )

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )

    assert response.status_code == 201
    assert response.json() == {
        "order_id": "ORDER-001",
        "store_id": "STORE-001",
        "items": [{"menu_id": "MENU-001", "quantity": 1, "unit_price": 9300}],
        "total_amount": 9300,
        "created_at": "2026-08-27T09:00:00+09:00",
        "status": "CONFIRMED",
    }
    with postgres_session_factory() as session:
        order = session.get(OrderRecord, "ORDER-001")
        balances = _balances(session)
        movements = session.scalars(
            select(InventoryMovementRecord)
            .where(InventoryMovementRecord.reference_id == "ORDER-001")
            .order_by(InventoryMovementRecord.ingredient_id)
        ).all()
        purchase_orders = session.scalars(
            select(PurchaseOrderRecord)
            .where(PurchaseOrderRecord.store_id == "STORE-001")
            .order_by(PurchaseOrderRecord.purchase_order_id)
        ).all()

    assert order is not None
    assert balances[("STORE-001", "ING-001")] == Decimal("10000")
    assert [(item.ingredient_id, item.quantity_delta) for item in movements] == [
        ("ING-001", Decimal("-150")),
        ("ING-002", Decimal("-100")),
        ("ING-003", Decimal("-50")),
        ("ING-004", Decimal("-10")),
    ]
    assert all(item.movement_type == "SALE_CONSUMPTION" for item in movements)
    assert all(item.occurred_at == fixed_now for item in movements)
    assert [
        (item.purchase_order_id, item.ordered_quantity) for item in purchase_orders
    ] == [("PO-001", Decimal("40000"))]
    assert purchase_orders[0].ordered_at == fixed_now
    assert purchase_orders[0].expected_at == fixed_now + timedelta(days=2)
    _assert_reconciled(postgres_session_factory)


def test_demo_purchase_order_bootstrap_reuses_outbox_and_is_idempotent(
    postgres_session_factory, settings, fixed_now, monkeypatch
) -> None:
    monkeypatch.setenv("DEMO_OPERATIONS_ENABLED", "true")
    monkeypatch.setenv("ENVIRONMENT", "dev")
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)

    payload = {
        "demo_run_id": "demo-test-run-001",
        "items": [{"ingredient_id": "ING-002", "quantity": "250"}],
    }
    with TestClient(app) as client:
        first = client.post(
            "/internal/demo/stores/STORE-001/purchase-orders", json=payload
        )
        second = client.post(
            "/internal/demo/stores/STORE-001/purchase-orders", json=payload
        )

    assert first.status_code == second.status_code == 201
    assert first.json() == second.json()
    purchase_order_id = first.json()["purchase_orders"][0]["purchase_order_id"]
    with postgres_session_factory() as session:
        purchase_orders = session.scalars(
            select(PurchaseOrderRecord).where(
                PurchaseOrderRecord.purchase_order_id == purchase_order_id
            )
        ).all()
        outbox = session.scalars(
            select(OutboxEventRecord).where(
                OutboxEventRecord.aggregate_id == purchase_order_id
            )
        ).all()
    assert len(purchase_orders) == len(outbox) == 1
    assert outbox[0].event_type == "purchase_order_created"


def test_demo_purchase_order_bootstrap_is_disabled_by_default(
    postgres_session_factory, settings, fixed_now, monkeypatch
) -> None:
    monkeypatch.delenv("DEMO_OPERATIONS_ENABLED", raising=False)
    monkeypatch.setenv("ENVIRONMENT", "dev")
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    with TestClient(app) as client:
        response = client.post(
            "/internal/demo/stores/STORE-001/purchase-orders",
            json={
                "demo_run_id": "demo-disabled",
                "items": [{"ingredient_id": "ING-002", "quantity": "250"}],
            },
        )
    assert (response.status_code, response.json()["code"]) == (
        403,
        "DEMO_OPERATIONS_DISABLED",
    )


def test_postgres_multi_item_order_aggregates_shared_ingredients(
    postgres_session_factory, settings, fixed_now
) -> None:
    base_snapshot = _snapshot_for_order(settings, ing_001_quantity=Decimal("20000"))
    snapshot = replace(
        base_snapshot,
        inventory=(
            *base_snapshot.inventory,
            SnapshotInventory("STORE-001", "ING-006", Decimal("5000"), "g", 0),
        ),
    )
    app = _bootstrap_app(
        postgres_session_factory,
        settings,
        fixed_now,
        snapshot,
        _id_factory("ORDER-BASKET"),
    )

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={
                "items": [
                    {"menu_id": "MENU-001", "quantity": 2},
                    {"menu_id": "MENU-003", "quantity": 1},
                ]
            },
        )

    assert response.status_code == 201
    assert response.json()["total_amount"] == 28900
    with postgres_session_factory() as session:
        items = session.scalars(
            select(OrderItemRecord)
            .where(OrderItemRecord.order_id == "ORDER-BASKET")
            .order_by(OrderItemRecord.menu_id)
        ).all()
        movements = session.scalars(
            select(InventoryMovementRecord)
            .where(InventoryMovementRecord.reference_id == "ORDER-BASKET")
            .order_by(InventoryMovementRecord.ingredient_id)
        ).all()
        outbox = session.scalars(
            select(OutboxEventRecord).where(
                OutboxEventRecord.event_type == "inventory_consumed"
            )
        ).all()

    assert [(item.menu_id, item.quantity, item.unit_price) for item in items] == [
        ("MENU-001", 2, 9300),
        ("MENU-003", 1, 10300),
    ]
    assert [(item.ingredient_id, item.quantity_delta) for item in movements] == [
        ("ING-001", Decimal("-300")),
        ("ING-002", Decimal("-380")),
        ("ING-003", Decimal("-100")),
        ("ING-004", Decimal("-35")),
        ("ING-006", Decimal("-80")),
    ]
    assert {
        record.payload["data"]["ingredient_id"]: record.payload["data"][
            "consumed_quantity"
        ]
        for record in outbox
    }["ING-002"] == "380"


def test_postgres_order_queues_contract_valid_pending_outbox_events(
    postgres_session_factory, settings, fixed_now
) -> None:
    snapshot = _snapshot_for_order(settings, ing_001_quantity=Decimal("10150"))
    app = _bootstrap_app(
        postgres_session_factory,
        settings,
        fixed_now,
        snapshot,
        _id_factory("ORDER-OUTBOX", "PO-OUTBOX"),
    )

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )

    assert response.status_code == 201
    with postgres_session_factory() as session:
        records = session.scalars(select(OutboxEventRecord)).all()
    assert {record.event_type for record in records} == {
        "order_created",
        "inventory_consumed",
        "purchase_order_created",
    }
    assert len(records) == 6
    assert len({record.event_id for record in records}) == 6
    assert all(record.published_at is None for record in records)
    assert all(record.attempt_count == 0 for record in records)
    assert all(record.available_at == fixed_now for record in records)
    assert all(record.created_at == fixed_now for record in records)
    assert all(set(record.payload) == _ENVELOPE_FIELDS for record in records)
    order_event = next(
        record for record in records if record.event_type == "order_created"
    )
    assert (order_event.aggregate_type, order_event.aggregate_id) == (
        "ORDER",
        "ORDER-OUTBOX",
    )
    assert order_event.payload["data"] == {
        "order_id": "ORDER-OUTBOX",
        "store_id": "STORE-001",
        "items": [{"menu_id": "MENU-001", "quantity": 1, "unit_price": 9300}],
        "total_amount": 9300,
    }
    consumed = sorted(
        (
            record.payload["data"]["ingredient_id"],
            record.payload["data"]["consumed_quantity"],
        )
        for record in records
        if record.event_type == "inventory_consumed"
    )
    assert consumed == [
        ("ING-001", "150"),
        ("ING-002", "100"),
        ("ING-003", "50"),
        ("ING-004", "10"),
    ]
    assert {
        record.payload["data"]["inventory_sequence"]
        for record in records
        if record.event_type == "inventory_consumed"
    } == {1}
    purchase_event = next(
        record for record in records if record.event_type == "purchase_order_created"
    )
    assert (purchase_event.aggregate_type, purchase_event.aggregate_id) == (
        "PURCHASE_ORDER",
        "PO-OUTBOX",
    )
    assert purchase_event.payload["data"]["purchase_order_sequence"] == 1
    _assert_reconciled(postgres_session_factory)


def test_postgres_snapshot_inventory_version_continues_in_first_realtime_event(
    postgres_session_factory, settings, fixed_now
) -> None:
    snapshot = _snapshot_for_order(settings, ing_001_quantity=Decimal("20000"))
    snapshot = replace(
        snapshot,
        inventory=tuple(replace(item, version=41) for item in snapshot.inventory),
    )
    app = _bootstrap_app(
        postgres_session_factory,
        settings,
        fixed_now,
        snapshot,
        _id_factory("ORDER-SEQUENCE-CONTINUITY"),
    )

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )
    assert response.status_code == 201

    with postgres_session_factory() as session:
        inventory = session.get(InventoryRecord, ("STORE-001", "ING-001"))
        consumed_event = session.scalar(
            select(OutboxEventRecord).where(
                OutboxEventRecord.event_type == "inventory_consumed",
                OutboxEventRecord.payload["data"]["ingredient_id"].astext == "ING-001",
            )
        )
    assert inventory is not None and inventory.version == 42
    assert consumed_event is not None
    assert consumed_event.payload["data"]["inventory_sequence"] == 42


def test_postgres_order_insufficient_or_missing_inventory_rolls_back(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    with postgres_session_factory() as session:
        before_balances = _balances(session)
        before_orders = session.scalar(select(func.count()).select_from(OrderRecord))
        before_movements = session.scalar(
            select(func.count()).select_from(InventoryMovementRecord)
        )
        before_pos = session.scalar(
            select(func.count()).select_from(PurchaseOrderRecord)
        )

    with TestClient(app) as client:
        insufficient = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 11}]},
        )
    assert (insufficient.status_code, insufficient.json()["code"]) == (
        409,
        "INSUFFICIENT_INVENTORY",
    )

    with postgres_session_factory.begin() as session:
        session.execute(
            delete(InventoryRecord).where(
                InventoryRecord.store_id == "STORE-001",
                InventoryRecord.ingredient_id == "ING-004",
            )
        )
    with TestClient(app) as client:
        missing = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )
    assert (missing.status_code, missing.json()["code"]) == (
        409,
        "INSUFFICIENT_INVENTORY",
    )

    with postgres_session_factory() as session:
        assert (
            session.scalar(select(func.count()).select_from(OrderRecord))
            == before_orders
        )
        assert (
            session.scalar(select(func.count()).select_from(InventoryMovementRecord))
            == before_movements
        )
        assert (
            session.scalar(select(func.count()).select_from(PurchaseOrderRecord))
            == before_pos
        )
        balances_after = _balances(session)
    assert balances_after == {
        key: value for key, value in before_balances.items() if key[1] != "ING-004"
    }


def test_postgres_order_rolls_back_mid_transaction(
    postgres_session_factory, settings, fixed_now, monkeypatch
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    service = app.state.runtime.service
    before = _state_counts_and_balances(postgres_session_factory)

    def fail_reorder(*args, **kwargs):
        del args, kwargs
        raise RuntimeError("test transaction failure")

    monkeypatch.setattr(service, "_evaluate_reorders", fail_reorder)
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )
    assert response.status_code == 500
    assert _state_counts_and_balances(postgres_session_factory) == before
    _assert_reconciled(postgres_session_factory)


def test_postgres_outbox_failure_rolls_back_all_order_state(
    postgres_session_factory, settings, fixed_now, monkeypatch
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    service = app.state.runtime.service
    before = _state_counts_and_balances(postgres_session_factory)

    def fail_outbox(*args, **kwargs):
        del args, kwargs
        raise RuntimeError("test outbox failure")

    monkeypatch.setattr(service, "_queue_outbox_events", fail_outbox)
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            headers={"Idempotency-Key": "rollback-outbox-key"},
        )
    assert response.status_code == 500
    assert _state_counts_and_balances(postgres_session_factory) == before
    _assert_reconciled(postgres_session_factory)


def test_postgres_concurrent_orders_lock_inventory_and_create_one_pending_po(
    postgres_session_factory, settings, fixed_now
) -> None:
    snapshot = _snapshot_for_order(settings, ing_001_quantity=Decimal("10300"))
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now, snapshot)
    service = app.state.runtime.service
    barrier = Barrier(2)

    def create() -> object:
        barrier.wait()
        try:
            return service.create_order("STORE-001", (("MENU-001", 1),))
        except OperationalApiError as error:
            return error

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = [
            future.result()
            for future in (executor.submit(create), executor.submit(create))
        ]

    assert not any(isinstance(result, OperationalApiError) for result in results)
    with postgres_session_factory() as session:
        orders = session.scalar(select(func.count()).select_from(OrderRecord))
        pending_pos = session.scalars(
            select(PurchaseOrderRecord).where(
                PurchaseOrderRecord.store_id == "STORE-001",
                PurchaseOrderRecord.status == PurchaseOrderStatus.ORDERED.value,
            )
        ).all()
        balance = session.get(InventoryRecord, ("STORE-001", "ING-001"))
    assert orders == 2
    assert len(pending_pos) == 1
    assert balance is not None
    assert balance.quantity == Decimal("10000")
    _assert_reconciled(postgres_session_factory)


def test_postgres_concurrent_orders_cannot_oversell(
    postgres_session_factory, settings, fixed_now
) -> None:
    snapshot = _snapshot_for_order(
        settings,
        ing_001_quantity=Decimal("150"),
        other_quantities={
            "ING-002": Decimal("100"),
            "ING-003": Decimal("50"),
            "ING-004": Decimal("10"),
        },
    )
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now, snapshot)
    service = app.state.runtime.service
    barrier = Barrier(2)

    def create() -> object:
        barrier.wait()
        try:
            return service.create_order("STORE-001", (("MENU-001", 1),))
        except OperationalApiError as error:
            return error

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = [
            future.result()
            for future in (executor.submit(create), executor.submit(create))
        ]

    assert sum(not isinstance(result, OperationalApiError) for result in results) == 1
    assert {
        result.code for result in results if isinstance(result, OperationalApiError)
    } == {"INSUFFICIENT_INVENTORY"}
    with postgres_session_factory() as session:
        assert session.scalar(select(func.count()).select_from(OrderRecord)) == 1
        assert (
            session.scalar(
                select(func.count())
                .select_from(InventoryMovementRecord)
                .where(InventoryMovementRecord.movement_type == "SALE_CONSUMPTION")
            )
            == 4
        )
        assert all(quantity >= 0 for quantity in _balances(session).values())
    _assert_reconciled(postgres_session_factory)


def test_postgres_order_idempotency_replays_completed_order_once(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    headers = {"Idempotency-Key": "order-retry-001"}

    with TestClient(app) as client:
        first = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            headers=headers,
        )
        replay = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"quantity": 1, "menu_id": "MENU-001"}]},
            headers=headers,
        )

    assert first.status_code == replay.status_code == 201
    assert replay.json() == first.json()
    with postgres_session_factory() as session:
        assert session.scalar(select(func.count()).select_from(OrderRecord)) == 1
        assert (
            session.scalar(
                select(func.count())
                .select_from(InventoryMovementRecord)
                .where(InventoryMovementRecord.movement_type == "SALE_CONSUMPTION")
            )
            == 4
        )
        requests = session.scalars(select(IdempotencyRequestRecord)).all()
        balance = session.get(InventoryRecord, ("STORE-001", "ING-001"))
    assert len(requests) == 1
    assert requests[0].status == "COMPLETED"
    assert requests[0].order_id == first.json()["order_id"]
    assert balance is not None
    assert balance.quantity == Decimal("12195.5")
    with postgres_session_factory() as session:
        assert session.scalar(select(func.count()).select_from(OutboxEventRecord)) == 5
    _assert_reconciled(postgres_session_factory)


def test_postgres_order_idempotency_rejects_different_payload(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    headers = {"Idempotency-Key": "order-conflict-001"}

    with TestClient(app) as client:
        first = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            headers=headers,
        )
        conflict = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 2}]},
            headers=headers,
        )

    assert first.status_code == 201
    assert (conflict.status_code, conflict.json()["code"]) == (
        409,
        "IDEMPOTENCY_KEY_REUSED",
    )
    with postgres_session_factory() as session:
        assert session.scalar(select(func.count()).select_from(OrderRecord)) == 1
        assert (
            session.scalar(
                select(func.count())
                .select_from(InventoryMovementRecord)
                .where(InventoryMovementRecord.movement_type == "SALE_CONSUMPTION")
            )
            == 4
        )
        assert (
            session.scalar(select(func.count()).select_from(IdempotencyRequestRecord))
            == 1
        )
        assert session.scalar(select(func.count()).select_from(OutboxEventRecord)) == 5
    _assert_reconciled(postgres_session_factory)


def test_postgres_order_idempotency_failure_does_not_reserve_key(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    headers = {"Idempotency-Key": "failed-order-key"}

    with TestClient(app) as client:
        rejected = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 11}]},
            headers=headers,
        )
        accepted = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            headers=headers,
        )

    assert (rejected.status_code, rejected.json()["code"]) == (
        409,
        "INSUFFICIENT_INVENTORY",
    )
    assert accepted.status_code == 201
    with postgres_session_factory() as session:
        assert session.scalar(select(func.count()).select_from(OrderRecord)) == 1
        assert (
            session.scalar(select(func.count()).select_from(IdempotencyRequestRecord))
            == 1
        )


def test_postgres_order_idempotency_same_key_is_concurrent_safe(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    service = app.state.runtime.service
    barrier = Barrier(2)

    def create() -> object:
        barrier.wait()
        try:
            return service.create_order(
                "STORE-001",
                (("MENU-001", 1),),
                idempotency_key="concurrent-order-key",
            )
        except OperationalApiError as error:
            return error

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = [
            future.result()
            for future in (executor.submit(create), executor.submit(create))
        ]

    assert not any(isinstance(result, OperationalApiError) for result in results)
    assert len({result.order_id for result in results}) == 1
    with postgres_session_factory() as session:
        assert session.scalar(select(func.count()).select_from(OrderRecord)) == 1
        assert (
            session.scalar(
                select(func.count())
                .select_from(InventoryMovementRecord)
                .where(InventoryMovementRecord.movement_type == "SALE_CONSUMPTION")
            )
            == 4
        )
        assert (
            session.scalar(select(func.count()).select_from(IdempotencyRequestRecord))
            == 1
        )
    _assert_reconciled(postgres_session_factory)


def test_postgres_order_idempotency_concurrent_payload_conflict(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    service = app.state.runtime.service
    barrier = Barrier(2)

    def create(quantity: int) -> object:
        barrier.wait()
        try:
            return service.create_order(
                "STORE-001",
                (("MENU-001", quantity),),
                idempotency_key="concurrent-conflict-key",
            )
        except OperationalApiError as error:
            return error

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = [
            future.result()
            for future in (
                executor.submit(create, 1),
                executor.submit(create, 2),
            )
        ]

    assert sum(not isinstance(result, OperationalApiError) for result in results) == 1
    assert {
        result.code for result in results if isinstance(result, OperationalApiError)
    } == {"IDEMPOTENCY_KEY_REUSED"}
    with postgres_session_factory() as session:
        assert session.scalar(select(func.count()).select_from(OrderRecord)) == 1
        assert (
            session.scalar(select(func.count()).select_from(IdempotencyRequestRecord))
            == 1
        )
    _assert_reconciled(postgres_session_factory)


def test_postgres_order_idempotency_key_header_is_bounded(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    with TestClient(app) as client:
        empty = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            headers={"Idempotency-Key": ""},
        )
        too_long = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            headers={"Idempotency-Key": "x" * 129},
        )
    assert empty.status_code == too_long.status_code == 422


def test_postgres_receipt_is_early_atomic_and_reconciled(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    with TestClient(app) as client:
        response = client.post("/stores/STORE-001/purchase-orders/PO-001/receive")
        duplicate = client.post("/stores/STORE-001/purchase-orders/PO-001/receive")

    assert response.status_code == 200
    assert response.json() == {
        "purchase_order_id": "PO-001",
        "store_id": "STORE-001",
        "status": "RECEIVED",
        "received_quantity": "5000",
        "received_at": "2026-08-27T09:00:00+09:00",
        "remaining_quantity": "17345.5",
    }
    assert (duplicate.status_code, duplicate.json()["code"]) == (
        409,
        "PURCHASE_ORDER_ALREADY_RECEIVED",
    )
    with postgres_session_factory() as session:
        movement = session.scalar(
            select(InventoryMovementRecord).where(
                InventoryMovementRecord.movement_type == "RECEIPT"
            )
        )
        purchase_order = session.get(PurchaseOrderRecord, "PO-001")
        inventory = session.get(InventoryRecord, ("STORE-001", "ING-001"))
        outbox = session.scalar(select(OutboxEventRecord))
    assert movement is not None
    assert movement.reference_type == "PURCHASE_ORDER"
    assert movement.reference_id == "PO-001"
    assert movement.quantity_delta == Decimal("5000")
    assert movement.occurred_at == fixed_now
    assert purchase_order is not None
    assert purchase_order.status == PurchaseOrderStatus.RECEIVED.value
    assert purchase_order.received_at == fixed_now
    assert purchase_order.version == 2
    assert inventory is not None
    assert inventory.version == 1
    assert outbox is not None
    assert outbox.event_type == "inventory_received"
    assert outbox.aggregate_type == "PURCHASE_ORDER"
    assert outbox.aggregate_id == "PO-001"
    assert outbox.payload["data"]["received_quantity"] == "5000"
    assert outbox.payload["data"]["inventory_sequence"] == 1
    assert outbox.payload["data"]["purchase_order_sequence"] == 2
    assert outbox.payload["occurred_at"] == fixed_now.isoformat()
    assert outbox.published_at is None
    assert outbox.attempt_count == 0
    _assert_reconciled(postgres_session_factory)


def test_postgres_receipt_outbox_failure_rolls_back_receipt_state(
    postgres_session_factory, settings, fixed_now, monkeypatch
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    service = app.state.runtime.service
    before = _state_counts_and_balances(postgres_session_factory)

    def fail_outbox(*args, **kwargs):
        del args, kwargs
        raise RuntimeError("test receipt outbox failure")

    monkeypatch.setattr(service, "_queue_outbox_events", fail_outbox)
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.post("/stores/STORE-001/purchase-orders/PO-001/receive")

    assert response.status_code == 500
    assert _state_counts_and_balances(postgres_session_factory) == before
    _assert_reconciled(postgres_session_factory)


def test_postgres_concurrent_receipt_applies_once(
    postgres_session_factory, settings, fixed_now
) -> None:
    app = _bootstrap_app(postgres_session_factory, settings, fixed_now)
    service = app.state.runtime.service
    barrier = Barrier(2)

    def receive() -> object:
        barrier.wait()
        try:
            return service.receive_purchase_order("STORE-001", "PO-001")
        except OperationalApiError as error:
            return error

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = [
            future.result()
            for future in (executor.submit(receive), executor.submit(receive))
        ]

    assert sum(not isinstance(result, OperationalApiError) for result in results) == 1
    assert {
        result.code for result in results if isinstance(result, OperationalApiError)
    } == {"PURCHASE_ORDER_ALREADY_RECEIVED"}
    with postgres_session_factory() as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(InventoryMovementRecord)
                .where(InventoryMovementRecord.movement_type == "RECEIPT")
            )
            == 1
        )
        assert session.scalar(select(func.count()).select_from(OutboxEventRecord)) == 1
    _assert_reconciled(postgres_session_factory)


def test_postgres_outbox_payload_matches_file_mode_contract(
    postgres_session_factory, settings, fixed_now
) -> None:
    file_publisher = InMemoryEventPublisher()
    file_app = create_app(
        settings,
        lambda: fixed_now,
        file_publisher,
        _id_factory("FILE-ORDER", "FILE-1", "FILE-2", "FILE-3", "FILE-4", "FILE-5"),
    )
    postgres_app = _bootstrap_app(
        postgres_session_factory,
        settings,
        fixed_now,
        id_factory=_id_factory("FILE-ORDER"),
    )

    with TestClient(file_app) as client:
        file_response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )
    with TestClient(postgres_app) as client:
        postgres_response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )

    assert file_response.status_code == postgres_response.status_code == 201
    with postgres_session_factory() as session:
        outbox_payloads = [
            record.payload for record in session.scalars(select(OutboxEventRecord))
        ]
    file_payloads = [_without_event_id(event) for event in file_publisher.events]
    assert _canonical_documents(file_payloads) == _canonical_documents(
        [_without_event_id(document) for document in outbox_payloads]
    )


def _bootstrap_app(
    postgres_session_factory,
    settings: BackendSettings,
    fixed_now,
    snapshot: HistoricalSnapshot | None = None,
    id_factory=None,
):
    master_data = load_master_data(settings.master_data_dir)
    effective_snapshot = snapshot or load_historical_snapshot(settings.snapshot_path)
    with postgres_session_factory() as session:
        bootstrap_postgres_from_snapshot(
            session, master_data, effective_snapshot, lambda: fixed_now
        )
    postgres_settings = replace(
        settings,
        persistence_backend=PersistenceBackend.POSTGRES,
        database_url=os.environ["TEST_DATABASE_URL"],
    )
    return create_app(postgres_settings, lambda: fixed_now, id_factory=id_factory)


def _snapshot_for_order(
    settings: BackendSettings,
    ing_001_quantity: Decimal,
    other_quantities: dict[str, Decimal] | None = None,
) -> HistoricalSnapshot:
    snapshot = load_historical_snapshot(settings.snapshot_path)
    quantities = {"ING-001": ing_001_quantity, **(other_quantities or {})}
    return replace(
        snapshot,
        inventory=tuple(
            replace(item, quantity=quantities.get(item.ingredient_id, Decimal("5000")))
            for item in snapshot.inventory
        ),
        pending_purchase_orders=tuple(
            item
            for item in snapshot.pending_purchase_orders
            if item.store_id != "STORE-001"
        ),
    )


def _id_factory(*identifiers: str):
    iterator = iter(identifiers)
    return lambda: next(iterator)


def _balances(session) -> dict[tuple[str, str], Decimal]:
    return {
        (record.store_id, record.ingredient_id): record.quantity
        for record in session.scalars(select(InventoryRecord))
    }


def _state_counts_and_balances(session_factory):
    with session_factory() as session:
        return (
            _balances(session),
            session.scalar(select(func.count()).select_from(OrderRecord)),
            session.scalar(select(func.count()).select_from(InventoryMovementRecord)),
            session.scalar(select(func.count()).select_from(PurchaseOrderRecord)),
            session.scalar(select(func.count()).select_from(IdempotencyRequestRecord)),
            session.scalar(select(func.count()).select_from(OutboxEventRecord)),
        )


def _without_event_id(event: EventEnvelope | dict[str, object]) -> dict[str, object]:
    document = (
        restaurant_contract().normalize(event)
        if isinstance(event, EventEnvelope)
        else dict(event)
    )
    document.pop("event_id")
    return document


def _canonical_documents(documents: list[dict[str, object]]) -> list[str]:
    return sorted(
        json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        for document in documents
    )


def _assert_reconciled(session_factory) -> None:
    with session_factory() as session:
        balances = _balances(session)
        movement_totals = {
            (store_id, ingredient_id): quantity
            for store_id, ingredient_id, quantity in session.execute(
                select(
                    InventoryMovementRecord.store_id,
                    InventoryMovementRecord.ingredient_id,
                    func.sum(InventoryMovementRecord.quantity_delta),
                ).group_by(
                    InventoryMovementRecord.store_id,
                    InventoryMovementRecord.ingredient_id,
                )
            )
        }
    assert movement_totals == balances
