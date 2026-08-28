"""Generator compatibility imports must resolve to the shared contract source."""

from restaurant_contract.event import EventEnvelope
from restaurant_contract.schema_provider import LocalSchemaProvider
from restaurant_contract.validator import restaurant_contract

from app.contracts.restaurant import restaurant_contract as compatibility_contract
from app.core.event import EventEnvelope as compatibility_envelope
from app.schemas.local import LocalSchemaProvider as compatibility_provider


def test_generator_contract_compatibility_imports_use_shared_package() -> None:
    assert compatibility_envelope is EventEnvelope
    assert compatibility_provider is LocalSchemaProvider
    assert compatibility_contract is restaurant_contract
