"""Pure publication planning for periodic Gold candidates.

The planner is intentionally independent of Athena/S3.  An adapter can execute
the returned plan only after every candidate has passed validation.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any


class GoldRunStatus(StrEnum):
    PREPARE = "PREPARE"
    REFERENCE_READY = "REFERENCE_READY"
    BUILD_CANDIDATES = "BUILD_CANDIDATES"
    VALIDATE = "VALIDATE"
    PUBLISH = "PUBLISH"
    VERIFY = "VERIFY"
    COMPLETE = "COMPLETE"
    FAILED = "FAILED"
    NO_ELIGIBLE_DATA = "NO_ELIGIBLE_DATA"


@dataclass(frozen=True, slots=True)
class GoldCandidate:
    dataset: str
    location: str
    row_count: int
    valid: bool


@dataclass(frozen=True, slots=True)
class GoldPublicationPlan:
    processing_run_id: str
    reference_snapshot_id: str
    candidates: tuple[GoldCandidate, ...]

    def validate(self) -> None:
        if not self.candidates:
            raise ValueError("NO_ELIGIBLE_DATA")
        if len({candidate.dataset for candidate in self.candidates}) != len(
            self.candidates
        ):
            raise ValueError("duplicate Gold candidate dataset")
        invalid = [
            candidate.dataset
            for candidate in self.candidates
            if candidate.row_count <= 0 or not candidate.valid
        ]
        if invalid:
            raise ValueError(f"candidate validation failed: {', '.join(invalid)}")

    def publishable(self) -> bool:
        try:
            self.validate()
        except ValueError:
            return False
        return True


def candidate_location(bucket: str, dataset: str, processing_run_id: str) -> str:
    return f"s3://{bucket}/gold/{dataset}/runs/{processing_run_id}/"


def manifest_key(processing_run_id: str) -> str:
    return f"ops/gold-runs/processing_run_id={processing_run_id}/manifest.json"


def validate_current_pointer(document: dict[str, Any]) -> None:
    """Validate the run-level pointer before exposing it to readers."""
    required = {"processing_run_id", "reference_snapshot_id", "datasets"}
    if not required.issubset(document):
        raise ValueError("current pointer is missing required fields")
    datasets = document["datasets"]
    if not isinstance(datasets, dict) or {
        spec for spec in datasets
    } != {
        "store_ingredient_consumption_baseline",
        "area_ingredient_consumption_baseline",
        "cohort_ingredient_consumption_baseline",
        "store_menu_sales_baseline",
        "area_menu_sales_baseline",
        "cohort_menu_sales_baseline",
        "hq_store_daily_performance",
    }:
        raise ValueError("current pointer must contain all Gold datasets")
