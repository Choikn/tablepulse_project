"""Schemaless Avro serialization for validated Restaurant EventEnvelope values."""

from __future__ import annotations

from io import BytesIO

from fastavro import schemaless_writer

from restaurant_contract.event import EventEnvelope
from restaurant_contract.schema_provider import LocalSchemaProvider
from restaurant_contract.validator import RestaurantEventContract, restaurant_contract


class AvroSerializer:
    """Serialize one contract-valid event to schemaless Avro bytes."""

    def __init__(
        self,
        schema_provider: LocalSchemaProvider | None = None,
        contract: RestaurantEventContract | None = None,
    ) -> None:
        self._schema_provider = schema_provider or LocalSchemaProvider()
        self._contract = contract or restaurant_contract()

    def serialize(self, event: EventEnvelope) -> bytes:
        schema = self._schema_provider.get(event.event_type)
        schema_event_type = schema.get("contract_event_type")
        if not isinstance(schema_event_type, str):
            msg = "Avro schema is missing contract_event_type"
            raise ValueError(msg)
        output = BytesIO()
        schemaless_writer(
            output,
            schema,
            self._contract.normalize(event, schema_event_type),
        )
        return output.getvalue()
