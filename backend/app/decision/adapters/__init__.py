"""TRE-40 storage adapters for the pure TRE-39 Decision Core."""

from .baseline import AthenaGoldBaselineReader
from .operational import PostgresDecisionReferenceReader
from .realtime import DynamoDBRealtimePrimitiveReader

__all__ = [
    "AthenaGoldBaselineReader",
    "DynamoDBRealtimePrimitiveReader",
    "PostgresDecisionReferenceReader",
]
