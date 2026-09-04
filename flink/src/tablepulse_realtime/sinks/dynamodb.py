"""projection write용 멱등 조건부 DynamoDB sink.

실시간 파이프라인은 at-least-once라 모든 write는 freshness 조건이 붙은 upsert다.
오래된 재시도(더 낮은 ``settlement_version`` / ``provisional_updated_at`` /
``input_record_count``)는 조건에 걸려 실패하고, 더 새로운 행을 덮어쓰는 대신
조용히 무시된다.
"""

from __future__ import annotations

from typing import Any

from tablepulse_realtime.projections import ProjectionWrite


def build_update_item_args(write: ProjectionWrite) -> dict[str, Any]:
    """``Table.update_item`` (boto3 resource API)에 넘길 kwargs를 반환한다."""
    names: dict[str, str] = {}
    values: dict[str, object] = {}
    set_parts: list[str] = []
    for index, (attr, value) in enumerate(write.to_item().items()):
        if attr in ("PK", "SK"):
            continue
        name_ref = f"#a{index}"
        value_ref = f":a{index}"
        names[name_ref] = attr
        values[value_ref] = value
        set_parts.append(f"{name_ref} = {value_ref}")

    args: dict[str, Any] = {
        "Key": {"PK": write.pk, "SK": write.sk},
        "UpdateExpression": "SET " + ", ".join(set_parts),
        "ExpressionAttributeNames": names,
        "ExpressionAttributeValues": values,
    }

    if write.guard is not None:
        guard_name = "#guard"
        guard_value = ":guard"
        names[guard_name] = write.guard.attr
        values[guard_value] = write.guard.incoming
        args["ConditionExpression"] = (
            f"attribute_not_exists({guard_name}) OR {guard_name} < {guard_value}"
        )

    return args


class DynamoDbProjectionSink:
    """:class:`ProjectionWrite` 값을 단일 realtime 테이블에 upsert한다."""

    def __init__(
        self,
        table_name: str,
        *,
        dynamodb_resource: Any | None = None,
        region_name: str | None = None,
    ) -> None:
        resource = dynamodb_resource
        if resource is None:  # pragma: no cover - 런타임에서만 실행됨
            import boto3

            resource = boto3.resource("dynamodb", region_name=region_name)
        self._table = resource.Table(table_name)

    def apply(self, write: ProjectionWrite) -> bool:
        """write 한 건 적용. freshness guard가 거부하면 ``False`` 를 반환한다."""
        args = build_update_item_args(write)
        try:
            self._table.update_item(**args)
            return True
        except Exception as exc:  # noqa: BLE001 - 아래에서 좁힌다
            if _is_conditional_check_failure(exc):
                return False
            raise


def _is_conditional_check_failure(exc: Exception) -> bool:
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return False
    code = response.get("Error", {}).get("Code")
    return code == "ConditionalCheckFailedException"
