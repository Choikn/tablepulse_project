import pytest

from app.schemas.local import LocalSchemaProvider


def test_local_schema_provider_loads_and_caches_event_schema() -> None:
    provider = LocalSchemaProvider()

    first = provider.get("order_created")
    second = provider.get("order_created")

    assert first is second
    assert first["contract_event_type"] == "order_created"


def test_local_schema_provider_rejects_unknown_event_type() -> None:
    with pytest.raises(ValueError, match="unsupported restaurant event_type schema"):
        LocalSchemaProvider().get("unknown")
