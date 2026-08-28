"""Generator-produced Snapshot v1 must remain readable at the Backend boundary."""

from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from backend.app.snapshot import load_historical_snapshot

from app.domains.restaurant.inventory import InventoryBalance
from app.domains.restaurant.models import IngredientUnit
from app.domains.restaurant.procurement import PurchaseOrder, ReorderPolicy
from app.domains.restaurant.snapshot import HistoricalOperationalSnapshot


def test_backend_loader_accepts_generator_snapshot_v1(tmp_path) -> None:
    timestamp = datetime(2026, 8, 27, tzinfo=ZoneInfo("Asia/Seoul"))
    snapshot = HistoricalOperationalSnapshot(
        "1.0",
        timestamp,
        "generator-run",
        (
            InventoryBalance(
                "STORE-001", "ING-001", Decimal("10"), IngredientUnit.GRAM
            ),
        ),
        (
            PurchaseOrder(
                "PO-generator",
                "STORE-001",
                "SUP-001",
                "ING-001",
                Decimal("20"),
                IngredientUnit.GRAM,
                timestamp,
                timestamp,
                "generator-run",
            ),
        ),
        (ReorderPolicy("STORE-001", "ING-001", Decimal("5"), Decimal("20")),),
    )
    path = tmp_path / "generator-snapshot.json"
    snapshot.write(path)

    loaded = load_historical_snapshot(path)

    assert loaded.run_id == "generator-run"
    assert loaded.pending_purchase_orders[0].purchase_order_id == "PO-generator"
