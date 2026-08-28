"""Serializer selection for the current data-contract version."""

from app.serializers.avro import AvroSerializer
from app.serializers.json import JsonSerializer


def create_serializer(name: str) -> JsonSerializer | AvroSerializer:
    if name == "json":
        return JsonSerializer()
    if name == "avro":
        return AvroSerializer()
    msg = f"unsupported serializer: {name}"
    raise ValueError(msg)
