from __future__ import annotations

from pathlib import Path

from backend.app.snapshot import load_historical_snapshot


def test_local_integration_snapshot_is_historical_snapshot_v1_1() -> None:
    root = Path(__file__).resolve().parents[2]
    path = root / "backend/examples/snapshot.json"
    snapshot = load_historical_snapshot(path)

    assert snapshot.snapshot_schema_version == "1.1"
    assert snapshot.run_id == "local-integration-snapshot-001"
    assert snapshot.inventory[0].store_id == "STORE-001"
    assert snapshot.inventory[0].quantity == 10150
    [policy] = snapshot.inventory_policies
    assert policy.ingredient_id == "ING-001"
    assert policy.reorder_point == 10000


def test_compose_declares_postgres_bootstrap_backend_and_worker() -> None:
    root = Path(__file__).resolve().parents[2]
    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")

    for service in ("postgres:", "bootstrap:", "backend:", "outbox-worker:"):
        assert service in compose
    assert "realtime-producer:" in compose
    assert "BACKEND_URL: http://backend:8000" in compose
    assert "SERIALIZER" not in compose
    assert "WRITERS" not in compose
    assert "postgres-data:" in compose
    assert "backend-events:" in compose
    assert "PERSISTENCE_BACKEND: postgres" in compose
    assert "bootstrap_postgres.py" in compose
    assert "run_outbox_worker.py" in compose
    assert "./generator/seeds/restaurant:/inputs/master:ro" in compose
    assert (
        "${HISTORICAL_SNAPSHOT_PATH:-./backend/examples/snapshot.json}:/inputs/snapshot/snapshot.json:ro"
        in compose
    )
