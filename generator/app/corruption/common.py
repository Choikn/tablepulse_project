"""Format-independent and JSON structured corruption primitives."""

from __future__ import annotations

from enum import StrEnum


class CorruptionType(StrEnum):
    """Fault-injection kinds; they are not business scenarios."""

    MISSING_FIELD = "missing_field"
    NULL_REQUIRED = "null_required"
    WRONG_TYPE = "wrong_type"
    INVALID_TIMESTAMP = "invalid_timestamp"
    INVALID_ENUM = "invalid_enum"
    DUPLICATE = "duplicate"
    MALFORMED_SERIALIZATION = "malformed_serialization"
    INVALID_MENU_ID = "invalid_menu_id"
    INVALID_INGREDIENT_ID = "invalid_ingredient_id"
    NEGATIVE_QUANTITY = "negative_quantity"
    IMPOSSIBLE_PRICE = "impossible_price"


COMMON_JSON_TYPES = frozenset(
    {
        CorruptionType.MISSING_FIELD,
        CorruptionType.NULL_REQUIRED,
        CorruptionType.WRONG_TYPE,
        CorruptionType.INVALID_TIMESTAMP,
        CorruptionType.INVALID_ENUM,
        CorruptionType.DUPLICATE,
        CorruptionType.MALFORMED_SERIALIZATION,
    }
)
AVRO_TYPES = frozenset(
    {CorruptionType.DUPLICATE, CorruptionType.MALFORMED_SERIALIZATION}
)


def corrupt_common_json(
    document: dict[str, object], corruption_type: CorruptionType
) -> None:
    """Mutate a canonical JSON document after valid contract serialization."""
    data = _data(document)
    if corruption_type is CorruptionType.MISSING_FIELD:
        del data[sorted(data)[0]]
    elif corruption_type is CorruptionType.NULL_REQUIRED:
        data[sorted(data)[0]] = None
    elif corruption_type is CorruptionType.WRONG_TYPE:
        field_name = (
            "quantity"
            if "quantity" in data
            else "total_amount"
            if "total_amount" in data
            else sorted(data)[0]
        )
        data[field_name] = (
            "wrong-type" if field_name in {"quantity", "total_amount"} else 123
        )
    elif corruption_type is CorruptionType.INVALID_TIMESTAMP:
        document["occurred_at"] = "not-a-timestamp"
    elif corruption_type is CorruptionType.INVALID_ENUM:
        if "unit" in data:
            data["unit"] = "invalid-unit"
        else:
            document["domain"] = "invalid-domain"
    else:
        msg = f"not a structured common JSON corruption: {corruption_type}"
        raise ValueError(msg)


def _data(document: dict[str, object]) -> dict[str, object]:
    data = document.get("data")
    if not isinstance(data, dict):
        msg = "canonical event document must contain object data"
        raise ValueError(msg)
    return data
