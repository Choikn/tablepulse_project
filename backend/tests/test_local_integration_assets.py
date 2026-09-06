from __future__ import annotations

from pathlib import Path


def test_compose_declares_runtime_services_and_bootstrap_overlay() -> None:
    root = Path(__file__).resolve().parents[2]
    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
    bootstrap = (root / "docker-compose.bootstrap.yml").read_text(encoding="utf-8")

    for service in ("postgres:", "backend:", "outbox-worker:"):
        assert service in compose
    assert "bootstrap:" not in compose
    assert "realtime-producer:" in compose
    assert "BACKEND_URL: http://backend:8000" in compose
    assert "SERIALIZER" not in compose
    assert "WRITERS" not in compose
    assert "postgres-data:" in compose
    assert "backend-events:" in compose
    assert "PERSISTENCE_BACKEND: postgres" in compose
    assert "run_outbox_worker.py" in compose

    assert "bootstrap:" in bootstrap
    assert "bootstrap_postgres.py" in bootstrap
    assert "./generator/seeds/restaurant:/inputs/master:ro" in bootstrap
    assert "${HISTORICAL_SNAPSHOT_PATH:?Set HISTORICAL_SNAPSHOT_PATH" in bootstrap
    assert ":/inputs/snapshot/snapshot.json:ro" in bootstrap
