"""Bronze count 쿼리 결과 → ``{(store_id, ingredient_id): BronzeCount}``."""

from __future__ import annotations

from dataclasses import dataclass

Key = tuple[str, str]


@dataclass(frozen=True)
class BronzeCount:
    store_id: str
    ingredient_id: str
    raw_record_count: int
    unique_event_count: int
    max_sequence: int | None


def _int(value: str | None) -> int:
    return int(value) if value not in (None, "") else 0


def _opt_int(value: str | None) -> int | None:
    return int(value) if value not in (None, "") else None


def parse_count_rows(rows: list[dict[str, str]]) -> dict[Key, BronzeCount]:
    out: dict[Key, BronzeCount] = {}
    for row in rows:
        store_id = row.get("store_id") or ""
        ingredient_id = row.get("ingredient_id") or ""
        if not store_id or not ingredient_id:
            # ingredient가 없는 이벤트 타입이 섞여 들어온 경우 — 대조 대상 아님
            continue
        out[(store_id, ingredient_id)] = BronzeCount(
            store_id=store_id,
            ingredient_id=ingredient_id,
            raw_record_count=_int(row.get("raw_record_count")),
            unique_event_count=_int(row.get("unique_event_count")),
            max_sequence=_opt_int(row.get("max_sequence")),
        )
    return out
