from __future__ import annotations

import json
from pathlib import Path

from tablepulse_realtime.compatibility import (
    Compatibility,
    classify,
    deployment_allowed,
)
from tablepulse_realtime.state_contract import contract_dict


def test_stateful_operator_identity_and_descriptors_match() -> None:
    operators = contract_dict()["operators"]
    assert all(item["uid"] is None for item in operators)
    assert {item["logical_name"] for item in operators} == {
        "event-dedup",
        "inventory-projector",
        "purchase-order-projector",
        "store-sales",
        "menu-sales",
        "reconciliation",
    }


def test_machine_readable_contract_matches_executable_contract() -> None:
    path = Path(__file__).parents[1] / "stateful_topology.json"
    assert json.loads(path.read_text()) == contract_dict()


def test_unchanged_contract_is_allowed() -> None:
    findings = classify(contract_dict(), contract_dict())
    assert deployment_allowed(findings)
    assert all(
        item["classification"] == Compatibility.SAFE_STATEFUL_MIGRATION
        for item in findings
    )


def test_uid_change_is_blocked() -> None:
    baseline = contract_dict()
    current = contract_dict()
    baseline["identity_mode"] = "explicit-uid"
    current["identity_mode"] = "explicit-uid"
    baseline["operators"][0]["uid"] = "old"
    current["operators"][0]["uid"] = "changed"
    findings = classify(baseline, current)
    assert any(
        item["classification"] == Compatibility.STATE_MIGRATION_REQUIRED
        for item in findings
    )
    assert not deployment_allowed(findings)


def test_descriptor_change_is_blocked() -> None:
    baseline = contract_dict()
    current = contract_dict()
    current["operators"][-1]["state_descriptors"] = ["changed"]
    findings = classify(baseline, current)
    assert not deployment_allowed(findings)


def test_stateful_addition_is_explicitly_classified() -> None:
    baseline = contract_dict()
    current = contract_dict()
    current["operators"].append(
        {
            "logical_name": "new-projector",
            "uid": "tablepulse.new-projector.v1",
            "state_descriptors": ["new_state"],
            "key_by": "id",
        }
    )
    findings = classify(baseline, current)
    added = next(item for item in findings if item["operator"] == "new-projector")
    assert added["classification"] == Compatibility.SAFE_STATEFUL_ADDITION


def test_missing_baseline_is_unknown_and_blocked() -> None:
    findings = classify(None, contract_dict())
    assert findings[0]["classification"] == Compatibility.UNKNOWN
    assert not deployment_allowed(findings)


def test_legacy_deployed_identity_is_blocked_until_migration_is_proven() -> None:
    baseline = {"identity_mode": "legacy-auto-generated"}
    findings = classify(baseline, contract_dict())
    assert findings[0]["classification"] == Compatibility.UNKNOWN
    assert not deployment_allowed(findings)
