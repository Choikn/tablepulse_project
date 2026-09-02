import json
import random
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from app.domains.restaurant.inventory import (
    InventoryRequirement,
    InventoryState,
    load_initial_inventory,
)
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.domains.restaurant.models import IngredientUnit
from app.domains.restaurant.procurement import (
    PendingPurchaseOrderState,
    ProcurementProcessor,
    PurchaseOrder,
    load_reorder_policies,
    load_supplier_lead_time_policies,
)
from app.domains.restaurant.scenarios import (
    RestaurantScenario,
    ScenarioName,
    SupplierDelayWindow,
)

SEOUL = ZoneInfo("Asia/Seoul")
ORDERED_AT = datetime(2026, 1, 5, 12, 0, tzinfo=SEOUL)


def create_processor(
    seed: int = 42, lead_time_delay: RestaurantScenario | None = None
) -> tuple[ProcurementProcessor, InventoryState]:
    master_data = load_restaurant_master_data()
    inventory = InventoryState.from_initial_inventory(
        master_data, load_initial_inventory()
    )
    processor = ProcurementProcessor(
        master_data,
        inventory,
        load_reorder_policies(),
        load_supplier_lead_time_policies(),
        random.Random(seed),
        lead_time_delay=lead_time_delay,
    )
    return processor, inventory


def reduce_kimchi_to_reorder_point(inventory: InventoryState) -> None:
    inventory.consume((InventoryRequirement("STORE-001", "ING-001", Decimal("40000")),))


def test_reorder_creates_purchase_order_without_increasing_inventory() -> None:
    processor, inventory = create_processor()
    reduce_kimchi_to_reorder_point(inventory)

    events = processor.evaluate_reorders(ORDERED_AT, "simulation-001")

    assert len(events) == 1
    event = events[0]
    assert event.event_type == "purchase_order_created"
    assert event.source == "historical-generator"
    assert event.data["store_id"] == "STORE-001"
    assert event.data["ingredient_id"] == "ING-001"
    assert event.data["ordered_quantity"] == Decimal("40000")
    assert event.data["expected_at"] == ORDERED_AT + timedelta(days=2)
    assert inventory.balance_for("STORE-001", "ING-001").quantity == Decimal("10000")


def test_mvp_reorder_policy_blocks_duplicate_auto_order_while_pending() -> None:
    processor, inventory = create_processor()
    reduce_kimchi_to_reorder_point(inventory)

    first_events = processor.evaluate_reorders(ORDERED_AT, "simulation-001")
    second_events = processor.evaluate_reorders(ORDERED_AT, "simulation-001")

    assert len(first_events) == 1
    assert second_events == ()
    assert processor.pending_orders.has_pending("STORE-001", "ING-001")


def test_pending_state_can_store_multiple_orders_for_same_store_ingredient() -> None:
    pending = PendingPurchaseOrderState()
    first = PurchaseOrder(
        "po-001",
        "STORE-001",
        "SUP-001",
        "ING-001",
        Decimal("10"),
        IngredientUnit.GRAM,
        ORDERED_AT,
        ORDERED_AT,
        "simulation-001",
    )
    second = PurchaseOrder(
        "po-002",
        "STORE-001",
        "SUP-001",
        "ING-001",
        Decimal("20"),
        IngredientUnit.GRAM,
        ORDERED_AT,
        ORDERED_AT,
        "simulation-001",
    )

    pending.add(first)
    pending.add(second)

    assert pending.has_pending("STORE-001", "ING-001")
    assert pending.due_at(ORDERED_AT) == (first, second)


def test_receipt_is_derived_only_when_purchase_order_is_due() -> None:
    processor, inventory = create_processor()
    reduce_kimchi_to_reorder_point(inventory)
    processor.evaluate_reorders(ORDERED_AT, "simulation-001")

    assert processor.receive_due(ORDERED_AT + timedelta(days=1)) == ()
    assert inventory.balance_for("STORE-001", "ING-001").quantity == Decimal("10000")

    receipts = processor.receive_due(ORDERED_AT + timedelta(days=2))

    assert len(receipts) == 1
    receipt = receipts[0]
    assert receipt.event_type == "inventory_received"
    assert receipt.source == "historical-generator"
    assert receipt.occurred_at == ORDERED_AT + timedelta(days=2)
    assert receipt.data["received_quantity"] == Decimal("40000")
    assert receipt.data["remaining_quantity"] == Decimal("50000")
    assert inventory.balance_for("STORE-001", "ING-001").quantity == Decimal("50000")
    assert not processor.pending_orders.has_pending("STORE-001", "ING-001")


def test_procurement_events_are_reproducible_with_same_inputs_and_seed() -> None:
    first_processor, first_inventory = create_processor(seed=7)
    second_processor, second_inventory = create_processor(seed=7)
    reduce_kimchi_to_reorder_point(first_inventory)
    reduce_kimchi_to_reorder_point(second_inventory)

    first_orders = first_processor.evaluate_reorders(ORDERED_AT, "simulation-001")
    second_orders = second_processor.evaluate_reorders(ORDERED_AT, "simulation-001")
    first_receipts = first_processor.receive_due(ORDERED_AT + timedelta(days=2))
    second_receipts = second_processor.receive_due(ORDERED_AT + timedelta(days=2))

    assert first_orders == second_orders
    assert first_receipts == second_receipts


def test_inventory_receive_rejects_non_positive_quantity() -> None:
    _, inventory = create_processor()

    with pytest.raises(ValueError, match="received quantity"):
        inventory.receive("STORE-001", "ING-001", Decimal("0"))


def test_reorder_policy_loader_preserves_field_error_context(tmp_path) -> None:
    path = tmp_path / "reorder_policies.json"
    path.write_text(
        json.dumps(
            {
                "reorder_policies": [
                    {
                        "store_id": "STORE-001",
                        "ingredient_id": "ING-001",
                        "reorder_point": None,
                        "target_quantity": "20",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="'reorder_point' must be a decimal number"):
        load_reorder_policies(path)


def test_supplier_delay_applies_only_to_new_purchase_orders() -> None:
    delay = RestaurantScenario(
        ScenarioName.SUPPLIER_DELAY,
        supplier_delay_windows=(
            SupplierDelayWindow(
                ORDERED_AT,
                ORDERED_AT + timedelta(hours=1),
                "SUP-001",
                5,
            ),
        ),
    )
    processor, inventory = create_processor(lead_time_delay=delay)
    reduce_kimchi_to_reorder_point(inventory)

    orders = processor.evaluate_reorders(ORDERED_AT, "simulation-001")

    assert orders[0].data["expected_at"] == ORDERED_AT + timedelta(days=7)
    assert processor.receive_due(ORDERED_AT + timedelta(days=6)) == ()
    receipts = processor.receive_due(ORDERED_AT + timedelta(days=7))
    assert len(receipts) == 1


def test_supplier_delay_events_are_reproducible_with_same_seed() -> None:
    delay = RestaurantScenario(
        ScenarioName.SUPPLIER_DELAY,
        supplier_delay_windows=(
            SupplierDelayWindow(
                ORDERED_AT,
                ORDERED_AT + timedelta(hours=1),
                "SUP-001",
                5,
            ),
        ),
    )
    first, first_inventory = create_processor(seed=7, lead_time_delay=delay)
    second, second_inventory = create_processor(seed=7, lead_time_delay=delay)
    reduce_kimchi_to_reorder_point(first_inventory)
    reduce_kimchi_to_reorder_point(second_inventory)

    first_orders = first.evaluate_reorders(ORDERED_AT, "simulation-001")
    second_orders = second.evaluate_reorders(ORDERED_AT, "simulation-001")
    first_receipts = first.receive_due(ORDERED_AT + timedelta(days=7))
    second_receipts = second.receive_due(ORDERED_AT + timedelta(days=7))

    assert first_orders == second_orders
    assert first_receipts == second_receipts
