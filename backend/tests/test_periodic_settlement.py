from decimal import Decimal

from backend.app.periodic_settlement import compute_settlement


def _rows(*pairs: tuple[int, str]) -> list[dict[str, str]]:
    return [
        {
            "inventory_sequence": str(sequence),
            "remaining_quantity": quantity,
        }
        for sequence, quantity in pairs
    ]


def test_contiguous_cutoff_uses_absolute_remaining_quantity() -> None:
    result = compute_settlement(
        _rows((101, "47"), (102, "45"), (103, "55")),
        current_settled_sequence=100,
        current_settlement_version=3,
        store_id="STORE-001",
        ingredient_id="ING-001",
    )
    assert result is not None
    assert result.settled_sequence == 103
    assert result.settled_quantity == Decimal("55")
    assert result.settlement_version == 4


def test_gap_stops_before_missing_sequence() -> None:
    result = compute_settlement(
        _rows((101, "47"), (103, "55")),
        current_settled_sequence=100,
        current_settlement_version=3,
        store_id="STORE-001",
        ingredient_id="ING-001",
    )
    assert result is not None
    assert result.settled_sequence == 101
    assert result.settled_quantity == Decimal("47")


def test_conflicting_duplicate_sequence_does_not_advance() -> None:
    result = compute_settlement(
        _rows((101, "47"), (101, "48")),
        current_settled_sequence=100,
        current_settlement_version=3,
        store_id="STORE-001",
        ingredient_id="ING-001",
    )
    assert result is None


def test_cold_start_uses_oldest_available_absolute_anchor() -> None:
    result = compute_settlement(
        _rows((500, "12"), (501, "10")),
        current_settled_sequence=0,
        current_settlement_version=0,
        store_id="STORE-001",
        ingredient_id="ING-001",
    )
    assert result is not None
    assert result.settled_sequence == 501
    assert result.settled_quantity == Decimal("10")
