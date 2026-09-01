from decimal import Decimal

import pytest

from app.domains.restaurant.record_values import decimal_value, required_string


def test_required_string_accepts_only_non_empty_strings() -> None:
    assert required_string({"name": "value"}, "name") == "value"

    for value in (None, "", 1, True):
        with pytest.raises(ValueError, match="must be a non-empty string"):
            required_string({"name": value}, "name")


def test_decimal_value_preserves_seed_conversion_behavior() -> None:
    assert decimal_value({"quantity": "1.25"}, "quantity") == Decimal("1.25")
    assert decimal_value({"quantity": 2}, "quantity") == Decimal("2")

    for value in (None, "invalid"):
        with pytest.raises(ValueError, match="must be a decimal number"):
            decimal_value({"quantity": value}, "quantity")
