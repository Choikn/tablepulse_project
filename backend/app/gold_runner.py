"""Periodic Gold run configuration and run-level publication helpers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from .gold_baseline_sql import BASELINE_SPECS
from .gold_publication import candidate_location, manifest_key, validate_current_pointer


@dataclass(frozen=True, slots=True)
class PeriodicGoldRun:
    processing_run_id: str
    reference_snapshot_id: str
    as_of: datetime
    history_window_days: int = 84

    def __post_init__(self) -> None:
        if self.as_of.tzinfo is None or self.as_of.utcoffset() is None:
            raise ValueError("as_of must be timezone-aware")
        if self.history_window_days <= 0:
            raise ValueError("history_window_days must be positive")

    @property
    def window_start(self) -> datetime:
        return self.as_of - timedelta(days=self.history_window_days)

    def manifest(self, *, status: str, phase: str) -> dict[str, object]:
        return {
            "processing_run_id": self.processing_run_id,
            "status": status,
            "phase": phase,
            "as_of": self.as_of.isoformat(),
            "window_start": self.window_start.isoformat(),
            "history_window_days": self.history_window_days,
            "reference_snapshot_id": self.reference_snapshot_id,
            "datasets": {},
        }


def candidate_table_name(dataset: str, processing_run_id: str) -> str:
    safe = "".join(ch if ch.isalnum() else "_" for ch in processing_run_id)
    return f"{dataset}__candidate__{safe}"


def current_pointer(bucket: str, run: PeriodicGoldRun) -> dict[str, object]:
    pointer = {
        "processing_run_id": run.processing_run_id,
        "reference_snapshot_id": run.reference_snapshot_id,
        "as_of": run.as_of.isoformat(),
        "window_start": run.window_start.isoformat(),
        "history_window_days": run.history_window_days,
        "datasets": {
            spec.dataset: candidate_location(
                bucket, spec.dataset, run.processing_run_id
            )
            for spec in BASELINE_SPECS
        }
        | {"hq_store_daily_performance": candidate_location(
            bucket, "hq_store_daily_performance", run.processing_run_id
        )},
    }
    validate_current_pointer(pointer)
    return pointer


def run_manifest_key(run: PeriodicGoldRun) -> str:
    return manifest_key(run.processing_run_id)


def generated_run_id(now: datetime | None = None) -> str:
    timestamp = now or datetime.now(UTC)
    return f"gold-{timestamp:%Y%m%d-%H%M%S}"
