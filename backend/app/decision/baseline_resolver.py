"""Deterministic Store → Area → Cohort baseline selection."""

from __future__ import annotations

from collections.abc import Mapping

from .models import BaselineCandidate, BaselineSource, DecisionConfig


def _sufficient(
    candidate: BaselineCandidate,
    source: BaselineSource,
    config: DecisionConfig,
) -> bool:
    if source is BaselineSource.STORE:
        return (
            candidate.baseline_sample_days >= config.min_store_history_days
            and candidate.baseline_observation_count >= config.min_store_observations
        )
    return candidate.baseline_observation_count >= config.min_fallback_observations


def resolve_baseline(
    candidates: Mapping[BaselineSource, BaselineCandidate],
    config: DecisionConfig,
) -> BaselineCandidate | None:
    """Return the first sufficient candidate, or None for realtime-only."""
    for source in (BaselineSource.STORE, BaselineSource.AREA, BaselineSource.COHORT):
        candidate = candidates.get(source)
        if candidate is not None and _sufficient(candidate, source, config):
            return candidate
    return None
