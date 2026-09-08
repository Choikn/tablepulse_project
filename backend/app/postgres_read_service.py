"""PostgreSQL-backed Store-scoped operational read models for D7-B."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from backend.app.db_models import (
    BootstrapMetadata,
    InventoryRecord,
    PurchaseOrderRecord,
    StoreOperationalStatusRecord,
)
from backend.app.master_data import BackendMasterData, Store, StoreMenu
from backend.app.postgres_bootstrap import BOOTSTRAP_KEY
from backend.app.service import (
    InventoryItemView,
    MenuAvailabilityView,
    OperationalApiError,
    PurchaseOrderView,
)
from backend.app.state import PurchaseOrderStatus
from sqlalchemy import select, text
from sqlalchemy.orm import Session, sessionmaker


@dataclass(frozen=True, slots=True)
class PostgresReadinessError(Exception):
    message: str


class PostgresOperationalReadService:
    """Read current operational projections without deriving balances from ledger."""

    def __init__(
        self,
        master_data: BackendMasterData,
        session_factory: sessionmaker[Session],
    ) -> None:
        self._master_data = master_data
        self._session_factory = session_factory
        self._stores = {store.store_id: store for store in master_data.stores}
        self._menus = {menu.menu_id: menu for menu in master_data.menus}
        self._ingredients = {
            ingredient.ingredient_id: ingredient
            for ingredient in master_data.ingredients
        }
        self._recipes_by_menu: dict[str, tuple[tuple[str, Decimal], ...]] = {}
        for recipe in master_data.recipes:
            self._recipes_by_menu.setdefault(recipe.menu_id, ())
            self._recipes_by_menu[recipe.menu_id] += (
                (recipe.ingredient_id, recipe.quantity),
            )

    def assert_ready(self) -> None:
        """Check only DB connectivity and the explicit bootstrap marker."""
        try:
            with self._session_factory() as session:
                session.execute(text("SELECT 1"))
                marker = session.get(BootstrapMetadata, BOOTSTRAP_KEY)
        except Exception as error:
            raise PostgresReadinessError(
                "PostgreSQL connection is unavailable"
            ) from error
        if marker is None:
            raise PostgresReadinessError(
                "PostgreSQL operational state is not bootstrapped"
            )

    def master_data_for_realtime(self) -> BackendMasterData:
        """Return the PostgreSQL-sourced Stable Master Data used by this runtime."""
        return self._master_data

    def inventory_for(self, store_id: str) -> tuple[InventoryItemView, ...]:
        with self._session_factory() as session:
            self._validate_store(session, store_id)
            records = session.scalars(
                select(InventoryRecord)
                .where(InventoryRecord.store_id == store_id)
                .order_by(InventoryRecord.ingredient_id)
            ).all()
        return tuple(
            InventoryItemView(
                record.ingredient_id,
                self._ingredients[record.ingredient_id].name,
                record.quantity,
                record.unit,
            )
            for record in records
        )

    def menu_availability_for(self, store_id: str) -> tuple[MenuAvailabilityView, ...]:
        with self._session_factory() as session:
            self._validate_store(session, store_id)
            balances = {
                record.ingredient_id: record.quantity
                for record in session.scalars(
                    select(InventoryRecord).where(InventoryRecord.store_id == store_id)
                )
            }
        return tuple(
            MenuAvailabilityView(
                store_menu.menu_id,
                self._menus[store_menu.menu_id].name,
                store_menu.unit_price,
                self._is_available(store_menu.menu_id, balances),
            )
            for store_menu in self._active_store_menus(store_id)
        )

    def purchase_orders_for(
        self,
        store_id: str,
        status: PurchaseOrderStatus | None = None,
        ingredient_ids: tuple[str, ...] | None = None,
        latest: bool = False,
    ) -> tuple[PurchaseOrderView, ...]:
        with self._session_factory() as session:
            self._validate_store(session, store_id)
            filters = [PurchaseOrderRecord.store_id == store_id]
            if status is not None:
                filters.append(PurchaseOrderRecord.status == status.value)
            if ingredient_ids is not None:
                filters.append(PurchaseOrderRecord.ingredient_id.in_(ingredient_ids))
            query = select(PurchaseOrderRecord).where(*filters)
            if latest:
                query = query.distinct(PurchaseOrderRecord.ingredient_id).order_by(
                    PurchaseOrderRecord.ingredient_id,
                    PurchaseOrderRecord.ordered_at.desc(),
                    PurchaseOrderRecord.purchase_order_id.desc(),
                )
            else:
                query = query.order_by(
                    PurchaseOrderRecord.expected_at,
                    PurchaseOrderRecord.purchase_order_id,
                )
            records = session.scalars(query).all()
        return tuple(
            PurchaseOrderView(
                record.purchase_order_id,
                record.supplier_id,
                record.ingredient_id,
                record.ordered_quantity,
                record.unit,
                record.ordered_at,
                record.expected_at,
                PurchaseOrderStatus(record.status),
                record.received_at,
            )
            for record in records
        )

    def _validate_store(self, session: Session, store_id: str) -> None:
        store = self._store(store_id)
        if not store.is_active:
            raise OperationalApiError(409, "STORE_INACTIVE", f"{store_id} is inactive")
        status = session.get(StoreOperationalStatusRecord, store_id)
        if status is None or status.status == "NOT_INITIALIZED":
            raise OperationalApiError(
                409,
                "STORE_NOT_INITIALIZED",
                f"{store_id} has no operational state",
            )

    def _store(self, store_id: str) -> Store:
        try:
            return self._stores[store_id]
        except KeyError as error:
            raise OperationalApiError(
                404,
                "STORE_NOT_FOUND",
                f"{store_id} does not exist",
            ) from error

    def _active_store_menus(self, store_id: str) -> tuple[StoreMenu, ...]:
        return tuple(
            sorted(
                (
                    item
                    for item in self._master_data.store_menus
                    if item.store_id == store_id and item.is_active
                ),
                key=lambda item: item.menu_id,
            )
        )

    def _is_available(self, menu_id: str, balances: dict[str, Decimal]) -> bool:
        return all(
            balances.get(ingredient_id, Decimal("0")) >= quantity
            for ingredient_id, quantity in self._recipes_by_menu[menu_id]
        )
