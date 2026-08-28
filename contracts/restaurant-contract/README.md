# Restaurant Event Contract v1

This workspace package is the single contract source used by the Generator and
the Restaurant Backend. It contains `EventEnvelope`, Restaurant validation,
local Avro schema lookup, and JSON/Avro serializers; it contains no Generator
or Backend orchestration.

Version policy:

- `1.0`: current contract
- `1.x`: backward-compatible optional field addition with an Avro default
- `2.0`: required field, name, type, semantic, or wire representation change

Decimal values use canonical strings in v1. Schemaless Avro bytes require
external `domain + event_type` routing to locate the matching schema.
