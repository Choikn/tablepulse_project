"""Versioned contract for the stateful operators in the realtime job.

The values in this module are deliberately boring: changing an operator UID or a
descriptor name is a state migration, not a cosmetic refactor.  The deployment
gate imports this contract without importing PyFlink.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class StatefulOperatorContract:
    logical_name: str
    uid: str
    state_descriptors: tuple[str, ...]
    key_by: str


STATEFUL_OPERATORS: tuple[StatefulOperatorContract, ...] = (
    StatefulOperatorContract(
        "event-dedup", "tablepulse.dedup.v1", ("dedup_seen",), "event_id"
    ),
    StatefulOperatorContract(
        "inventory-projector",
        "tablepulse.inventory-projector.v1",
        ("inventory_projector",),
        "store_id+ingredient_id",
    ),
    StatefulOperatorContract(
        "purchase-order-projector",
        "tablepulse.purchase-order-projector.v1",
        ("purchase_order_projector",),
        "purchase_order_id",
    ),
    StatefulOperatorContract(
        "store-sales", "tablepulse.store-sales.v1", ("store_sales",), "store_id"
    ),
    StatefulOperatorContract(
        "menu-sales", "tablepulse.menu-sales.v1", ("menu_sales",), "store_id+menu_id"
    ),
    StatefulOperatorContract(
        "reconciliation",
        "tablepulse.reconciliation.v1",
        ("recon_acc", "recon_tracker", "recon_open_windows"),
        "store_id+ingredient_id",
    ),
)


def contract_dict() -> dict[str, object]:
    operators = []
    for item in STATEFUL_OPERATORS:
        value = asdict(item)
        value["state_descriptors"] = list(item.state_descriptors)
        operators.append(value)
    return {"contract_version": 1, "operators": operators}


def write_contract(path: str | Path) -> None:
    Path(path).write_text(json.dumps(contract_dict(), indent=2) + "\n")
