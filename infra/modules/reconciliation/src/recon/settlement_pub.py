"""Settlement 컨트롤 메시지 빌드 + settlement Kinesis publish.

메시지 스키마는 ``flink/src/tablepulse_realtime/settlement.py`` 와 반드시 일치:
flat JSON, ``settled_quantity`` 는 **decimal 문자열**, ``settlement_version`` 은
양의 정수, ``settled_at`` 은 tz offset 포함 ISO-8601. partition key 는 논리적으로
``(store_id, ingredient_id)``.
"""

from __future__ import annotations

import json

MESSAGE_TYPE = "inventory_settlement"


def build_message(
    *,
    store_id: str,
    ingredient_id: str,
    settled_sequence: int,
    settled_quantity: str,
    settlement_version: int,
    settled_at: str,
    reconciliation_run_id: str,
) -> dict:
    if settled_sequence <= 0:
        raise ValueError("settled_sequence must be positive")
    if settlement_version <= 0:
        raise ValueError("settlement_version must be positive")
    return {
        "message_type": MESSAGE_TYPE,
        "store_id": store_id,
        "ingredient_id": ingredient_id,
        "settled_sequence": int(settled_sequence),
        "settled_quantity": str(settled_quantity),
        "settlement_version": int(settlement_version),
        "settled_at": settled_at,
        "reconciliation_run_id": reconciliation_run_id,
    }


def partition_key(store_id: str, ingredient_id: str) -> str:
    return f"{store_id}#{ingredient_id}"


def publish(kinesis_client, stream_name: str, message: dict) -> str:
    resp = kinesis_client.put_record(
        StreamName=stream_name,
        PartitionKey=partition_key(
            message["store_id"], message["ingredient_id"]
        ),
        Data=json.dumps(message).encode("utf-8"),
    )
    return resp.get("SequenceNumber", "")
