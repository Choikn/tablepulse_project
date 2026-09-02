import random
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from app.core.event import EventEnvelope
from app.domains.restaurant.inventory import (
    InsufficientInventoryError,
    InventoryState,
    load_initial_inventory,
)
from app.domains.restaurant.master_data import load_restaurant_master_data
from app.domains.restaurant.sales import SalesInventoryProcessor

SEOUL = ZoneInfo("Asia/Seoul")
OCCURRED_AT = datetime(2026, 1, 5, 12, 0, tzinfo=SEOUL)


def create_order(menu_id: str = "MENU-001", quantity: int = 2) -> EventEnvelope:
    return EventEnvelope(
        schema_version="1.0",
        event_id="event-order-001",
        event_type="order_created",
        domain="restaurant",
        source="historical-generator",
        occurred_at=OCCURRED_AT,
        run_id="simulation-001",
        data={
            "order_id": "order-001",
            "store_id": "STORE-001",
            "items": [{"menu_id": menu_id, "quantity": quantity, "unit_price": 9000}],
            "total_amount": 9000 * quantity,
        },
    )


def create_processor(seed: int = 42) -> tuple[SalesInventoryProcessor, InventoryState]:
    master_data = load_restaurant_master_data()
    inventory = InventoryState.from_initial_inventory(
        master_data, load_initial_inventory()
    )
    processor = SalesInventoryProcessor(master_data, inventory, random.Random(seed))
    return processor, inventory


def test_sales_processor_derives_one_consumption_event_per_recipe_ingredient() -> None:
    processor, inventory = create_processor()

    events = processor.process(create_order())

    assert len(events) == 4
    by_ingredient = {event.data["ingredient_id"]: event for event in events}
    kimchi = by_ingredient["ING-001"]
    assert kimchi.event_type == "inventory_consumed"
    assert kimchi.occurred_at == OCCURRED_AT
    assert kimchi.run_id == "simulation-001"
    assert kimchi.data == {
        "store_id": "STORE-001",
        "order_id": "order-001",
        "ingredient_id": "ING-001",
        "consumed_quantity": Decimal("300"),
        "unit": "g",
        "remaining_quantity": Decimal("49700"),
        "inventory_sequence": 1,
    }
    assert inventory.balance_for("STORE-001", "ING-001").quantity == Decimal("49700")


def test_sales_processor_is_reproducible_for_same_order_seed_and_inventory() -> None:
    first_processor, _ = create_processor(seed=7)
    second_processor, _ = create_processor(seed=7)

    first_events = first_processor.process(create_order())
    second_events = second_processor.process(create_order())

    assert first_events == second_events


def test_sales_processor_preserves_inventory_and_emits_no_events_on_shortage() -> None:
    processor, inventory = create_processor()
    original = inventory.balance_for("STORE-001", "ING-001")

    with pytest.raises(InsufficientInventoryError):
        processor.process(create_order(quantity=999999))

    assert inventory.balance_for("STORE-001", "ING-001") == original


def test_sales_processor_requires_restaurant_order_created_event() -> None:
    processor, _ = create_processor()
    non_order_event = EventEnvelope(
        schema_version="1.0",
        event_id="event-1",
        event_type="inventory_consumed",
        domain="restaurant",
        source="historical-generator",
        occurred_at=OCCURRED_AT,
        run_id="simulation-001",
        data={},
    )

    with pytest.raises(ValueError, match="requires a restaurant order_created"):
        processor.process(non_order_event)
