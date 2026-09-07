#!/usr/bin/env python3
"""Validate the checked-in state contract before a Flink deployment."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from tablepulse_realtime.compatibility import classify, deployment_allowed
from tablepulse_realtime.state_contract import contract_dict


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline", type=Path)
    args = parser.parse_args()
    baseline = (
        json.loads(args.baseline.read_text())
        if args.baseline
        else contract_dict()
    )
    findings = classify(baseline, contract_dict())
    for finding in findings:
        print(json.dumps(finding, sort_keys=True))
    if not deployment_allowed(findings):
        print(
            "State compatibility gate BLOCKED: "
            "migration/reset/unknown change detected"
        )
        return 1
    print("State compatibility gate PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
