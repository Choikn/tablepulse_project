"""DynamoDB inventory_realtime_state to TRE-39 normalized input."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation

from ..models import DataQualityStatus, RealtimeInventoryPrimitive


class RealtimeAdapterError(ValueError):
    pass


class DynamoDBRealtimePrimitiveReader:
    def __init__(
        self,
        client,
        table_name: str,
        *,
        as_of: datetime | None = None,
        stale_after: timedelta = timedelta(minutes=15),
    ) -> None:
        self._client = client
        self._table_name = table_name
        self._as_of = as_of or datetime.now(UTC)
        self._stale_after = stale_after

    def read_realtime(
        self, store_id: str, ingredient_id: str
    ) -> RealtimeInventoryPrimitive | None:
        response = self._client.get_item(
            TableName=self._table_name,
            Key={
                "PK": {"S": f"STORE#{store_id}"},
                "SK": {"S": f"INGREDIENT#{ingredient_id}"},
            },
            ConsistentRead=True,
        )
        raw = response.get("Item")
        if raw is None:
            return None
        item = {key: _attribute(value, key) for key, value in raw.items()}
        if item.get("dataset") != "inventory_realtime_state":
            raise RealtimeAdapterError("unexpected DynamoDB dataset")
        if (
            item.get("store_id") != store_id
            or item.get("ingredient_id") != ingredient_id
        ):
            raise RealtimeAdapterError("DynamoDB item identity does not match its key")

        updated_at = _optional_datetime(item.get("provisional_updated_at"))
        explicit_quality = item.get("data_quality_status")
        if explicit_quality is None:
            quality = (
                DataQualityStatus.STALE
                if updated_at is None or self._as_of - updated_at > self._stale_after
                else DataQualityStatus.OK
            )
        else:
            try:
                quality = DataQualityStatus(str(explicit_quality))
            except ValueError as error:
                raise RealtimeAdapterError("unknown data_quality_status") from error

        recent = _optional_decimal(item.get("recent_consumption_quantity_1h"))
        if recent is not None and recent < 0:
            recent = None
            quality = DataQualityStatus.INVALID
        return RealtimeInventoryPrimitive(
            store_id=store_id,
            ingredient_id=ingredient_id,
            current_quantity_projection=_decimal(
                item.get("current_quantity_projection"),
                "current_quantity_projection",
            ),
            # The storage value is quantity accumulated over exactly one hour,
            # so its numeric value equals the normalized per-hour rate.
            recent_consumption_rate_per_hour=recent,
            last_receipt_at=_optional_datetime(item.get("last_receipt_at")),
            provisional_updated_at=updated_at,
            last_applied_sequence=_optional_int(item.get("last_applied_sequence")),
            data_quality_status=quality,
        )


def _attribute(value: object, field: str) -> object:
    if not isinstance(value, dict) or len(value) != 1:
        raise RealtimeAdapterError(f"malformed DynamoDB attribute: {field}")
    kind, raw = next(iter(value.items()))
    if kind == "NULL":
        return None
    if kind in {"S", "N"}:
        return raw
    raise RealtimeAdapterError(f"unsupported DynamoDB attribute type: {field}")


def _decimal(value: object, field: str) -> Decimal:
    if value is None:
        raise RealtimeAdapterError(f"missing required field: {field}")
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise RealtimeAdapterError(f"invalid decimal field: {field}") from error


def _optional_decimal(value: object) -> Decimal | None:
    return None if value is None else _decimal(value, "recent_consumption_quantity_1h")


def _optional_int(value: object) -> int | None:
    if value is None:
        return None
    try:
        return int(str(value))
    except ValueError as error:
        raise RealtimeAdapterError("invalid last_applied_sequence") from error


def _optional_datetime(value: object) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError as error:
        raise RealtimeAdapterError("invalid datetime field") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise RealtimeAdapterError("datetime field must be timezone-aware")
    return parsed
