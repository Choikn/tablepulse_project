"""Equivalent restore gate tests for environments without a local Flink runtime.

The AWS application remains untouched when these cases fail. A MiniCluster test
can be added when the optional PyFlink integration dependency is available.
"""

from __future__ import annotations

from copy import deepcopy

from tablepulse_realtime.compatibility import (
    Compatibility,
    classify,
    deployment_allowed,
)
from tablepulse_realtime.state_contract import contract_dict


def test_same_topology_restore_is_allowed() -> None:
    assert deployment_allowed(classify(contract_dict(), contract_dict()))


def test_stateless_logic_change_keeps_state_contract() -> None:
    current = deepcopy(contract_dict())
    current["stateless_logic_revision"] = "v2"
    assert deployment_allowed(classify(contract_dict(), current))


def test_stateful_addition_is_explicitly_classified() -> None:
    current = deepcopy(contract_dict())
    current["operators"].append(
        {
            "logical_name": "new-projector",
            "uid": "tablepulse.new-projector.v1",
            "state_descriptors": ["new_state"],
            "key_by": "id",
        }
    )
    finding = next(
        item
        for item in classify(contract_dict(), current)
        if item["operator"] == "new-projector"
    )
    assert finding["classification"] == Compatibility.SAFE_STATEFUL_ADDITION


def test_incompatible_operator_identity_blocks_restore() -> None:
    current = deepcopy(contract_dict())
    current["operators"][0]["uid"] = "tablepulse.dedup.v2"
    assert not deployment_allowed(classify(contract_dict(), current))


def test_state_descriptor_incompatibility_blocks_restore() -> None:
    current = deepcopy(contract_dict())
    current["operators"][0]["state_descriptors"] = ["dedup_seen_v2"]
    assert not deployment_allowed(classify(contract_dict(), current))


def test_unknown_baseline_blocks_restore() -> None:
    assert not deployment_allowed(classify(None, contract_dict()))


def _verified_legacy_baseline() -> dict[str, object]:
    current = contract_dict()
    return {
        "identity_mode": "legacy-auto-generated",
        "restore_compatibility": {"legacy_to_explicit_uid": "VERIFIED"},
        "operators": [
            {
                "logical_name": item["logical_name"],
                "state_descriptors": item["state_descriptors"],
                "key_by": item["key_by"],
            }
            for item in current["operators"]
        ],
    }


def test_verified_legacy_restore_allows_explicit_uid_topology() -> None:
    findings = classify(_verified_legacy_baseline(), contract_dict())
    assert deployment_allowed(findings)
    assert all(
        item["reason"] == "legacy-to-explicit UID restore verified"
        for item in findings
    )


def test_verified_legacy_restore_still_blocks_descriptor_change() -> None:
    current = contract_dict()
    current["operators"][0]["state_descriptors"] = ["changed"]
    assert not deployment_allowed(classify(_verified_legacy_baseline(), current))
