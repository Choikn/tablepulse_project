"""Storage-independent ports consumed by TRE-40 decision orchestration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from .models import (
    BaselineCandidate,
    BaselineSource,
    DecisionReference,
    RealtimeInventoryPrimitive,
)


@dataclass(frozen=True, slots=True)
class StoreDecisionProfile:
    store_id: str
    area_id: str
    commercial_type: str
    store_size_bucket: str
    seat_count_bucket: str


class RealtimePrimitiveReader(Protocol):
    def read_realtime(
        self, store_id: str, ingredient_id: str
    ) -> RealtimeInventoryPrimitive | None: ...


class BaselineReader(Protocol):
    def read_baselines(
        self,
        profile: StoreDecisionProfile,
        ingredient_id: str,
        *,
        day_of_week: int,
        hour_of_day: int,
    ) -> dict[BaselineSource, BaselineCandidate]: ...


class DecisionReferenceReader(Protocol):
    def read_store_profile(self, store_id: str) -> StoreDecisionProfile: ...

    def read_reference(
        self, store_id: str, ingredient_id: str
    ) -> DecisionReference: ...

    def affected_menu_ids(self, ingredient_id: str) -> tuple[str, ...]: ...
