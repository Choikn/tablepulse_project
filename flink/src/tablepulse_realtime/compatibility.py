"""Conservative state-compatibility classification used by deployment gates."""

from __future__ import annotations

from enum import StrEnum
from typing import Any


class Compatibility(StrEnum):
    SAFE_STATELESS_CHANGE = "SAFE_STATELESS_CHANGE"
    SAFE_STATEFUL_ADDITION = "SAFE_STATEFUL_ADDITION"
    SAFE_STATEFUL_MIGRATION = "SAFE_STATEFUL_MIGRATION"
    STATE_MIGRATION_REQUIRED = "STATE_MIGRATION_REQUIRED"
    STATE_RESET_REQUIRED = "STATE_RESET_REQUIRED"
    UNKNOWN = "UNKNOWN"


def classify(
    baseline: dict[str, Any] | None, current: dict[str, Any]
) -> list[dict[str, str]]:
    """Compare two topology contracts and return conservative findings.

    Missing baseline information is UNKNOWN; deployment automation must not infer
    that an unrecognised topology is safe.
    """
    if baseline is None:
        return [
            {
                "classification": Compatibility.UNKNOWN,
                "reason": (
                    "deployed topology uses legacy auto-generated operator "
                    "identity; explicit UID migration is not proven"
                ),
            }
        ]
    if baseline.get("identity_mode") == "legacy-auto-generated":
        verification = baseline.get("restore_compatibility", {})
        current_mode = current.get("identity_mode", "explicit-uid")
        if current_mode == "legacy-auto-generated":
            old = {item["logical_name"]: item for item in baseline.get("operators", [])}
            if not old:
                return [
                    {
                        "classification": Compatibility.UNKNOWN,
                        "reason": "legacy topology contract is incomplete",
                    }
                ]
            existing_explicit = any(
                item.get("uid") is not None and item["logical_name"] in old
                for item in current.get("operators", [])
            )
            if existing_explicit:
                if verification.get("legacy_to_explicit_uid") != "VERIFIED":
                    return [
                        {
                            "classification": Compatibility.UNKNOWN,
                            "reason": "legacy to explicit UID restore is not verified",
                        }
                    ]
            findings: list[dict[str, str]] = []
            for item in current.get("operators", []):
                previous = old.get(item["logical_name"])
                if previous is None:
                    findings.append(
                        {
                            "operator": item["logical_name"],
                            "classification": Compatibility.SAFE_STATEFUL_ADDITION,
                        }
                    )
                elif previous.get("state_descriptors") != item.get("state_descriptors"):
                    findings.append(
                        {
                            "operator": item["logical_name"],
                            "classification": Compatibility.STATE_MIGRATION_REQUIRED,
                            "reason": "state descriptor changed",
                        }
                    )
                elif previous.get("key_by") != item.get("key_by"):
                    findings.append(
                        {
                            "operator": item["logical_name"],
                            "classification": Compatibility.STATE_MIGRATION_REQUIRED,
                            "reason": "keyBy changed",
                        }
                    )
                else:
                    findings.append(
                        {
                            "operator": item["logical_name"],
                            "classification": Compatibility.SAFE_STATEFUL_MIGRATION,
                            "reason": "legacy topology identity preserved",
                        }
                    )
            removed = set(old) - {
                item["logical_name"] for item in current.get("operators", [])
            }
            findings.extend(
                {
                    "operator": name,
                    "classification": Compatibility.STATE_MIGRATION_REQUIRED,
                    "reason": "stateful operator removed",
                }
                for name in sorted(removed)
            )
            return findings
        if verification.get("legacy_to_explicit_uid") != "VERIFIED":
            return [
                {
                    "classification": Compatibility.UNKNOWN,
                    "reason": (
                        "deployed topology uses legacy auto-generated operator "
                        "identity; explicit UID migration is not proven"
                    ),
                }
            ]
        # A real restore exercise has proved that the legacy operator identity
        # maps to the current explicit UID graph. Continue checking the parts
        # that can still invalidate restore (descriptor, key, and topology
        # membership); UID inequality itself is the verified migration.
        old = {item["logical_name"]: item for item in baseline.get("operators", [])}
        findings: list[dict[str, str]] = []
        for item in current.get("operators", []):
            previous = old.get(item["logical_name"])
            if previous is None:
                findings.append(
                    {
                        "operator": item["logical_name"],
                        "classification": Compatibility.SAFE_STATEFUL_ADDITION,
                    }
                )
                continue
            if previous.get("state_descriptors") != item.get("state_descriptors"):
                findings.append(
                    {
                        "operator": item["logical_name"],
                        "classification": Compatibility.STATE_MIGRATION_REQUIRED,
                        "reason": "state descriptor changed",
                    }
                )
            elif previous.get("key_by") != item.get("key_by"):
                findings.append(
                    {
                        "operator": item["logical_name"],
                        "classification": Compatibility.STATE_MIGRATION_REQUIRED,
                        "reason": "keyBy changed",
                    }
                )
            else:
                findings.append(
                    {
                        "operator": item["logical_name"],
                        "classification": Compatibility.SAFE_STATEFUL_MIGRATION,
                        "reason": "legacy-to-explicit UID restore verified",
                    }
                )
        removed = set(old) - {
            item["logical_name"] for item in current.get("operators", [])
        }
        findings.extend(
            {
                "operator": name,
                "classification": Compatibility.STATE_MIGRATION_REQUIRED,
                "reason": "stateful operator removed",
            }
            for name in sorted(removed)
        )
        return findings
    old = {item["logical_name"]: item for item in baseline.get("operators", [])}
    findings: list[dict[str, str]] = []
    for item in current.get("operators", []):
        name = item["logical_name"]
        previous = old.get(name)
        if previous is None:
            findings.append(
                {
                    "operator": name,
                    "classification": Compatibility.SAFE_STATEFUL_ADDITION,
                }
            )
            continue
        if previous.get("uid") != item.get("uid"):
            findings.append(
                {
                    "operator": name,
                    "classification": Compatibility.STATE_MIGRATION_REQUIRED,
                    "reason": "operator UID changed",
                }
            )
        elif previous.get("state_descriptors") != item.get("state_descriptors"):
            findings.append(
                {
                    "operator": name,
                    "classification": Compatibility.STATE_MIGRATION_REQUIRED,
                    "reason": "state descriptor changed",
                }
            )
        elif previous.get("key_by") != item.get("key_by"):
            findings.append(
                {
                    "operator": name,
                    "classification": Compatibility.STATE_MIGRATION_REQUIRED,
                    "reason": "keyBy changed",
                }
            )
        else:
            findings.append(
                {
                    "operator": name,
                    "classification": Compatibility.SAFE_STATELESS_CHANGE,
                }
            )
    removed = set(old) - {item["logical_name"] for item in current.get("operators", [])}
    findings.extend(
        {
            "operator": name,
            "classification": Compatibility.STATE_MIGRATION_REQUIRED,
            "reason": "stateful operator removed",
        }
        for name in sorted(removed)
    )
    return findings


def deployment_allowed(findings: list[dict[str, str]]) -> bool:
    return all(
        item["classification"]
        in {
            Compatibility.SAFE_STATELESS_CHANGE,
            Compatibility.SAFE_STATEFUL_ADDITION,
            Compatibility.SAFE_STATEFUL_MIGRATION,
        }
        for item in findings
    )
