"""실시간 오퍼레이터가 내보내는 DynamoDB projection 레코드.

오퍼레이터는 평범한 :class:`ProjectionWrite` 값만 만든다. AWS와 통신하는 건
DynamoDB sink뿐이다. 물리 테이블은 **1개**(single-table design)이고, 아이템은
PK/SK prefix로 구분한다 (``docs/data-platform-storage-layout.md`` §9,
``docs/data-processing/04-realtime-processing.md`` §2/§13/§14):

    inventory_realtime_state   PK = STORE#<store_id>   SK = INGREDIENT#<ingredient_id>
    purchase_order_realtime_state PK = STORE#<store_id> SK = PO#<purchase_order_id>
    store_realtime_sales       PK = STORE#<store_id>   SK = SALES
    store_menu_realtime_sales  PK = STORE#<store_id>   SK = MENU#<menu_id>
    reconciliation_window      PK = RECON#STORE#<store_id>#INGREDIENT#<id>
                               SK = WINDOW#<YYYY-MM-DDTHH:MM>
                               (TRE-29 detect Lambda가 소비: raw_source_count vs
                                Bronze raw_record_count, accounting/sequence 검사)

settlement 값(`settled_sequence` / `settled_quantity` / `settlement_version`)은 별도
아이템이 아니라 `inventory_realtime_state` 아이템 안에 embed한다.

수치 값은 문자열이 아니라 Decimal(DynamoDB Number)로 저장한다 — Decision Service의
계산·정렬 편의. ``04`` 문서의 문자열 예시는 JSON 표기 아티팩트일 뿐이다.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal


@dataclass(frozen=True, slots=True)
class FreshnessGuard:
    """행이 이미 가진 값보다 새로울 때만 write를 적용한다.

    sink는 이걸 조건식으로 바꾼다:
    ``attribute_not_exists(<attr>) OR <attr> < :incoming``.
    """

    attr: str
    incoming: object


@dataclass(frozen=True, slots=True)
class ProjectionWrite:
    """단일 realtime 테이블에 대한 멱등 upsert 한 건."""

    pk: str
    sk: str
    attributes: Mapping[str, object]
    guard: FreshnessGuard | None = None

    def to_item(self) -> dict[str, object]:
        """전체 아이템 이미지(키 + 속성). 스칼라 타입은 wire-safe하게 변환."""
        item: dict[str, object] = {"PK": self.pk, "SK": self.sk}
        for key, value in self.attributes.items():
            item[key] = _scalar(value)
        return item


def _scalar(value: object) -> object:
    if isinstance(value, datetime):
        return _iso(value)
    if isinstance(value, float):  # binary float가 DynamoDB에 닿지 않게
        raise TypeError("float attributes are not allowed; use Decimal")
    return value


def _iso(value: datetime) -> str:
    return value.isoformat()


def _window_sk(window_start: datetime) -> str:
    return f"WINDOW#{window_start.strftime('%Y-%m-%dT%H:%M')}"


# --- 빌더 -------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class InventoryStateRecord:
    store_id: str
    ingredient_id: str
    current_quantity_projection: Decimal | None
    unit: str
    recent_consumption_quantity_1h: Decimal
    last_applied_sequence: int
    settled_sequence: int
    settled_quantity: Decimal
    settlement_version: int
    provisional_updated_at: datetime
    # "settled" | "provisional" | "none" — current_quantity_projection의 근거
    quantity_basis: str = "none"
    last_receipt_at: datetime | None = None


def inventory_state_write(record: InventoryStateRecord) -> ProjectionWrite:
    return ProjectionWrite(
        pk=f"STORE#{record.store_id}",
        sk=f"INGREDIENT#{record.ingredient_id}",
        attributes={
            "dataset": "inventory_realtime_state",
            "store_id": record.store_id,
            "ingredient_id": record.ingredient_id,
            "current_quantity_projection": record.current_quantity_projection,
            "quantity_basis": record.quantity_basis,
            "unit": record.unit,
            "recent_consumption_quantity_1h": record.recent_consumption_quantity_1h,
            "last_receipt_at": record.last_receipt_at,
            "last_applied_sequence": record.last_applied_sequence,
            "settled_sequence": record.settled_sequence,
            "settled_quantity": record.settled_quantity,
            "settlement_version": record.settlement_version,
            "provisional_updated_at": record.provisional_updated_at,
        },
        guard=FreshnessGuard(
            "provisional_updated_at", _iso(record.provisional_updated_at)
        ),
    )


@dataclass(frozen=True, slots=True)
class PurchaseOrderStateRecord:
    store_id: str
    purchase_order_id: str
    supplier_id: str
    ingredient_id: str
    ordered_quantity: Decimal
    unit: str
    expected_at: datetime
    purchase_order_sequence: int
    provisional_updated_at: datetime


def purchase_order_state_write(record: PurchaseOrderStateRecord) -> ProjectionWrite:
    return ProjectionWrite(
        pk=f"STORE#{record.store_id}",
        sk=f"PO#{record.purchase_order_id}",
        attributes={
            "dataset": "purchase_order_realtime_state",
            "store_id": record.store_id,
            "purchase_order_id": record.purchase_order_id,
            "supplier_id": record.supplier_id,
            "ingredient_id": record.ingredient_id,
            "ordered_quantity": record.ordered_quantity,
            "unit": record.unit,
            "expected_at": record.expected_at,
            "purchase_order_sequence": record.purchase_order_sequence,
            "provisional_updated_at": record.provisional_updated_at,
        },
        guard=FreshnessGuard("purchase_order_sequence", record.purchase_order_sequence),
    )


@dataclass(frozen=True, slots=True)
class ReconciliationWindowRecord:
    store_id: str
    ingredient_id: str
    window_start: datetime
    # 이 오퍼레이터가 받은 원천 레코드 수. TRE-29가 Bronze raw_record_count와 대조.
    raw_source_count: int
    # 4개 outcome 버킷 합. TRE-29가 raw_source_count == accounted_count를 가드로 검사.
    accounted_count: int
    accepted_count: int
    duplicate_count: int
    parse_reject_count: int
    contract_reject_count: int
    max_seen_sequence: int
    last_contiguous_sequence: int
    unresolved_gap_count: int
    ttl: int | None = None

    @property
    def input_record_count(self) -> int:
        """하위호환 별칭."""
        return self.raw_source_count


def reconciliation_window_write(
    record: ReconciliationWindowRecord,
) -> ProjectionWrite:
    attributes: dict[str, object] = {
        "dataset": "reconciliation_window",
        "store_id": record.store_id,
        "ingredient_id": record.ingredient_id,
        "window_start": record.window_start,
        "raw_source_count": record.raw_source_count,
        "accounted_count": record.accounted_count,
        "accepted_count": record.accepted_count,
        "duplicate_count": record.duplicate_count,
        "parse_reject_count": record.parse_reject_count,
        "contract_reject_count": record.contract_reject_count,
        "max_seen_sequence": record.max_seen_sequence,
        "last_contiguous_sequence": record.last_contiguous_sequence,
        "unresolved_gap_count": record.unresolved_gap_count,
    }
    if record.ttl is not None:
        attributes["ttl"] = record.ttl
    return ProjectionWrite(
        pk=f"RECON#STORE#{record.store_id}#INGREDIENT#{record.ingredient_id}",
        sk=_window_sk(record.window_start),
        attributes=attributes,
        guard=FreshnessGuard("raw_source_count", record.raw_source_count),
    )


@dataclass(frozen=True, slots=True)
class StoreSalesRecord:
    store_id: str
    recent_order_count_5m: int
    today_order_count: int
    today_sales_amount: int
    provisional_updated_at: datetime
    business_day: str = ""


def store_sales_write(record: StoreSalesRecord) -> ProjectionWrite:
    return ProjectionWrite(
        pk=f"STORE#{record.store_id}",
        sk="SALES",
        attributes={
            "dataset": "store_realtime_sales",
            "store_id": record.store_id,
            "recent_order_count_5m": record.recent_order_count_5m,
            "today_order_count": record.today_order_count,
            "today_sales_amount": record.today_sales_amount,
            "business_day": record.business_day,
            "provisional_updated_at": record.provisional_updated_at,
        },
        guard=FreshnessGuard(
            "provisional_updated_at", _iso(record.provisional_updated_at)
        ),
    )


@dataclass(frozen=True, slots=True)
class StoreMenuSalesRecord:
    store_id: str
    menu_id: str
    business_day: str  # 매장 timezone 기준 YYYY-MM-DD (key 아님, 속성)
    today_quantity_sold: int
    today_order_count: int
    today_sales_amount: int
    provisional_updated_at: datetime
    ttl: int | None = None


def store_menu_sales_write(record: StoreMenuSalesRecord) -> ProjectionWrite:
    attributes: dict[str, object] = {
        "dataset": "store_menu_realtime_sales",
        "store_id": record.store_id,
        "menu_id": record.menu_id,
        "business_day": record.business_day,
        "today_quantity_sold": record.today_quantity_sold,
        "today_order_count": record.today_order_count,
        "today_sales_amount": record.today_sales_amount,
        "provisional_updated_at": record.provisional_updated_at,
    }
    if record.ttl is not None:
        attributes["ttl"] = record.ttl
    return ProjectionWrite(
        pk=f"STORE#{record.store_id}",
        sk=f"MENU#{record.menu_id}",
        attributes=attributes,
        guard=FreshnessGuard(
            "provisional_updated_at", _iso(record.provisional_updated_at)
        ),
    )
