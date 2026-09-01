from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest
from backend.app.events import FileEventPublisher, InMemoryEventPublisher
from backend.app.main import create_app
from fastapi.testclient import TestClient


@pytest.mark.parametrize("failure", ["write", "fsync", "replace"])
def test_atomic_write_failures_preserve_canonical_runtime_state(
    settings, fixed_now, monkeypatch, failure
) -> None:
    app = create_app(settings, lambda: fixed_now, InMemoryEventPublisher())
    store = app.state.runtime.store
    before = settings.runtime_state_path.read_bytes()
    original_open = Path.open

    if failure == "write":
        temporary_path = settings.runtime_state_path.with_suffix(".json.tmp")

        def fail_temporary_open(self: Path, *args, **kwargs):
            if self == temporary_path:
                raise OSError("simulated temporary write failure")
            return original_open(self, *args, **kwargs)

        monkeypatch.setattr(Path, "open", fail_temporary_open)
    elif failure == "fsync":

        def fail_fsync(descriptor: int) -> None:
            del descriptor
            raise OSError("simulated fsync failure")

        monkeypatch.setattr(
            "backend.app.storage.os.fsync",
            fail_fsync,
        )
    else:

        def fail_replace(self: Path, target: Path) -> Path:
            del self, target
            raise OSError("simulated replace failure")

        monkeypatch.setattr(Path, "replace", fail_replace)

    with pytest.raises(OSError):
        store.save(store.load())

    assert settings.runtime_state_path.read_bytes() == before
    assert not settings.runtime_state_path.with_suffix(".json.tmp").exists()


def test_stale_temporary_file_is_never_used_as_runtime_state(
    settings, fixed_now
) -> None:
    app = create_app(settings, lambda: fixed_now, InMemoryEventPublisher())
    temporary_path = settings.runtime_state_path.with_suffix(".json.tmp")
    temporary_path.write_text("{invalid temporary state", encoding="utf-8")

    restarted = create_app(settings, lambda: fixed_now, InMemoryEventPublisher())

    assert restarted.state.runtime.store.load().inventory == (
        app.state.runtime.store.load().inventory
    )


@pytest.mark.parametrize(
    "corruption",
    ["{invalid", '{"inventory": []}', '{"orders": []}'],
)
def test_corrupt_runtime_state_fails_startup_without_snapshot_fallback(
    settings, fixed_now, corruption
) -> None:
    create_app(settings, lambda: fixed_now, InMemoryEventPublisher())
    settings.runtime_state_path.write_text(corruption, encoding="utf-8")

    with pytest.raises(ValueError):
        create_app(settings, lambda: fixed_now, InMemoryEventPublisher())

    assert settings.runtime_state_path.read_text(encoding="utf-8") == corruption


@pytest.mark.parametrize(
    "kind", ["missing_field", "invalid_status", "invalid_quantity"]
)
def test_schema_invalid_runtime_state_fails_startup_without_snapshot_fallback(
    settings, fixed_now, kind
) -> None:
    create_app(settings, lambda: fixed_now, InMemoryEventPublisher())
    document = json.loads(settings.runtime_state_path.read_text(encoding="utf-8"))
    if kind == "missing_field":
        del document["inventory"]
    elif kind == "invalid_status":
        document["purchase_orders"][0]["status"] = "UNKNOWN"
    else:
        document["inventory"][0]["quantity"] = 123
    settings.runtime_state_path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ValueError):
        create_app(settings, lambda: fixed_now, InMemoryEventPublisher())


def test_order_publish_failure_survives_restart_and_retry_can_duplicate_order(
    settings, fixed_now
) -> None:
    app = create_app(settings, lambda: fixed_now, _FailingPublisher())

    with TestClient(app) as client:
        first = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )
        second = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )

    assert first.status_code == 500
    assert second.status_code == 500
    restarted = create_app(settings, lambda: fixed_now, InMemoryEventPublisher())
    state = restarted.state.runtime.store.load()
    assert len(state.orders) == 2
    assert next(
        item
        for item in state.inventory
        if item.store_id == "STORE-001" and item.ingredient_id == "ING-001"
    ).quantity == Decimal("12045.5")


def test_receipt_publish_failure_survives_restart_and_retry_is_blocked(
    settings, fixed_now
) -> None:
    app = create_app(settings, lambda: fixed_now, _FailingPublisher())

    with TestClient(app) as client:
        first = client.post("/stores/STORE-001/purchase-orders/PO-001/receive")
        second = client.post("/stores/STORE-001/purchase-orders/PO-001/receive")

    assert first.status_code == 500
    assert second.status_code == 409
    restarted = create_app(settings, lambda: fixed_now, InMemoryEventPublisher())
    state = restarted.state.runtime.store.load()
    purchase_order = next(
        item for item in state.purchase_orders if item.purchase_order_id == "PO-001"
    )
    assert purchase_order.status.value == "RECEIVED"
    assert purchase_order.received_at == fixed_now
    assert state.inventory[0].quantity == Decimal("17345.5")


def test_event_file_failure_does_not_rollback_committed_order(
    settings, fixed_now, tmp_path
) -> None:
    blocked_parent = tmp_path / "not-a-directory"
    blocked_parent.write_text("not a directory", encoding="utf-8")
    app = create_app(
        settings,
        lambda: fixed_now,
        FileEventPublisher(blocked_parent / "events.jsonl"),
    )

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


def test_corrupt_event_log_never_prevents_or_rebuilds_runtime_state(
    settings, fixed_now, tmp_path
) -> None:
    event_path = tmp_path / "events.jsonl"
    event_path.write_text("{invalid historical event\n", encoding="utf-8")
    app = create_app(
        settings,
        lambda: fixed_now,
        FileEventPublisher(event_path),
    )

    with TestClient(app) as client:
        response = client.post(
            "/stores/STORE-001/orders",
            json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
        )

    assert response.status_code == 201
    assert len(app.state.runtime.store.load().orders) == 1
    assert event_path.read_text(encoding="utf-8").startswith("{invalid historical")


def test_graceful_testclient_shutdown_keeps_committed_runtime_state(
    settings, fixed_now
) -> None:
    app = create_app(settings, lambda: fixed_now, InMemoryEventPublisher())

    with TestClient(app) as client:
        assert (
            client.post(
                "/stores/STORE-001/orders",
                json={"items": [{"menu_id": "MENU-001", "quantity": 1}]},
            ).status_code
            == 201
        )

    restarted = create_app(settings, lambda: fixed_now, InMemoryEventPublisher())
    assert len(restarted.state.runtime.store.load().orders) == 1


class _FailingPublisher:
    def publish(self, events: object) -> None:
        del events
        raise OSError("simulated event publisher failure")
