"""PostgreSQL operational state to TRE-39 DecisionReference."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from backend.app.db_models import (
    AreaRecord,
    IngredientRecord,
    InventoryPolicyRecord,
    PurchaseOrderRecord,
    RecipeRecord,
    StoreRecord,
    SupplierRecord,
)
from backend.app.gold_baseline_sql import seat_count_bucket
from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from ..models import DecisionReference
from ..ports import StoreDecisionProfile


class OperationalAdapterError(LookupError):
    pass


@dataclass(frozen=True, slots=True)
class OperationalDecisionConfig:
    safety_buffer_hours: Decimal = Decimal("2")
    target_coverage_hours: Decimal = Decimal("24")

    def __post_init__(self) -> None:
        if self.safety_buffer_hours < 0 or self.target_coverage_hours < 0:
            raise ValueError("operational decision config must be non-negative")


class PostgresDecisionReferenceReader:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
        config: OperationalDecisionConfig | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._config = config or OperationalDecisionConfig()

    def read_store_profile(self, store_id: str) -> StoreDecisionProfile:
        with self._session_factory() as session:
            row = session.execute(
                select(StoreRecord, AreaRecord)
                .join(AreaRecord, AreaRecord.area_id == StoreRecord.area_id)
                .where(StoreRecord.store_id == store_id)
            ).one_or_none()
        if row is None:
            raise OperationalAdapterError(f"store profile not found: {store_id}")
        store, area = row
        return StoreDecisionProfile(
            store_id=store.store_id,
            area_id=store.area_id,
            commercial_type=area.commercial_type,
            # TRE-31 uses the categorical Store Master value unchanged.
            store_size_bucket=store.store_size,
            seat_count_bucket=seat_count_bucket(store.seat_count),
        )

    def read_reference(self, store_id: str, ingredient_id: str) -> DecisionReference:
        with self._session_factory() as session:
            row = session.execute(
                select(IngredientRecord, SupplierRecord, InventoryPolicyRecord)
                .join(
                    SupplierRecord,
                    SupplierRecord.supplier_id == IngredientRecord.supplier_id,
                )
                .join(
                    InventoryPolicyRecord,
                    (
                        InventoryPolicyRecord.ingredient_id
                        == IngredientRecord.ingredient_id
                    )
                    & (InventoryPolicyRecord.store_id == store_id),
                )
                .where(IngredientRecord.ingredient_id == ingredient_id)
            ).one_or_none()
            outstanding = session.scalar(
                select(func.coalesce(func.sum(PurchaseOrderRecord.ordered_quantity), 0))
                .where(PurchaseOrderRecord.store_id == store_id)
                .where(PurchaseOrderRecord.ingredient_id == ingredient_id)
                .where(PurchaseOrderRecord.status == "ORDERED")
            )
        if row is None:
            raise OperationalAdapterError(
                f"decision reference not found: {store_id}/{ingredient_id}"
            )
        _, supplier, _ = row
        return DecisionReference(
            lead_time_hours=Decimal(supplier.lead_time_days * 24),
            safety_buffer_hours=self._config.safety_buffer_hours,
            target_coverage_hours=self._config.target_coverage_hours,
            outstanding_incoming_quantity=Decimal(outstanding or 0),
        )

    def affected_menu_ids(self, ingredient_id: str) -> tuple[str, ...]:
        with self._session_factory() as session:
            menu_ids = session.scalars(
                select(RecipeRecord.menu_id)
                .where(RecipeRecord.ingredient_id == ingredient_id)
                .distinct()
                .order_by(RecipeRecord.menu_id)
            ).all()
        return tuple(menu_ids)
