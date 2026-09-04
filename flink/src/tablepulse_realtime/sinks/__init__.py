""":class:`ProjectionWrite` 값을 실체화하는 sink들."""

from tablepulse_realtime.sinks.collecting import CollectingSink
from tablepulse_realtime.sinks.dynamodb import (
    DynamoDbProjectionSink,
    build_update_item_args,
)

__all__ = [
    "CollectingSink",
    "DynamoDbProjectionSink",
    "build_update_item_args",
]
