"""Kinesis boundary for already-serialized event payloads."""

from __future__ import annotations

from typing import Protocol


class KinesisClient(Protocol):
    """Narrow boto3 client surface used by KinesisWriter."""

    def put_record(
        self, *, StreamName: str, Data: bytes, PartitionKey: str
    ) -> object: ...


class KinesisWriter:
    """Writes bytes to one Kinesis stream without inspecting events."""

    def __init__(self, client: KinesisClient, stream_name: str) -> None:
        self._client = client
        self._stream_name = stream_name

    def write(self, payload: bytes, partition_key: str) -> None:
        if not partition_key:
            msg = "partition_key must not be empty"
            raise ValueError(msg)
        self._client.put_record(
            StreamName=self._stream_name,
            Data=payload,
            PartitionKey=partition_key,
        )

    def close(self) -> None:
        """The injected boto3 client does not need an explicit close."""
