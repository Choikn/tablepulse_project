"""Flink RECON#/WINDOW# 메타데이터 조회 (DynamoDB).

물리 테이블은 realtime single-table. RECON 행은
``PK = RECON#STORE#<store_id>#INGREDIENT#<ingredient_id>`` / ``SK = WINDOW#<ts>``.
매장이 1개라 ``Scan`` + ``begins_with(PK, 'RECON#STORE#')`` 로 충분하다.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

Key = tuple[str, str]

_PK_RE = re.compile(r"^RECON#STORE#(?P<store>.+)#INGREDIENT#(?P<ingredient>.+)$")


@dataclass(frozen=True)
class FlinkWindowRow:
    store_id: str
    ingredient_id: str
    raw_source_count: int
    accounted_count: int
    accepted_count: int
    duplicate_count: int
    parse_reject_count: int
    contract_reject_count: int
    max_seen_sequence: int
    last_contiguous_sequence: int
    unresolved_gap_count: int


def _n(item: dict, name: str, default: int = 0) -> int:
    cell = item.get(name)
    if not cell:
        return default
    return int(cell["N"]) if "N" in cell else int(cell.get("S", default))


def _s(item: dict, name: str, default: str = "") -> str:
    cell = item.get(name)
    return cell.get("S", default) if cell else default


def parse_row(item: dict) -> FlinkWindowRow | None:
    """DynamoDB client 포맷(``{"S": ...}`` / ``{"N": ...}``) item → row."""
    store_id = _s(item, "store_id")
    ingredient_id = _s(item, "ingredient_id")
    if not store_id or not ingredient_id:
        match = _PK_RE.match(_s(item, "PK"))
        if not match:
            return None
        store_id = store_id or match.group("store")
        ingredient_id = ingredient_id or match.group("ingredient")
    return FlinkWindowRow(
        store_id=store_id,
        ingredient_id=ingredient_id,
        # raw_source_count 미기재 행(구버전)은 accounted 합으로 fallback
        raw_source_count=_n(
            item,
            "raw_source_count",
            _n(item, "input_record_count"),
        ),
        accounted_count=_n(
            item,
            "accounted_count",
            _n(item, "accepted_count")
            + _n(item, "duplicate_count")
            + _n(item, "parse_reject_count")
            + _n(item, "contract_reject_count"),
        ),
        accepted_count=_n(item, "accepted_count"),
        duplicate_count=_n(item, "duplicate_count"),
        parse_reject_count=_n(item, "parse_reject_count"),
        contract_reject_count=_n(item, "contract_reject_count"),
        max_seen_sequence=_n(item, "max_seen_sequence"),
        last_contiguous_sequence=_n(item, "last_contiguous_sequence"),
        unresolved_gap_count=_n(item, "unresolved_gap_count"),
    )


def fetch_window_rows(
    ddb_client, table_name: str, window_sk: str
) -> dict[Key, FlinkWindowRow]:
    out: dict[Key, FlinkWindowRow] = {}
    kwargs: dict = {
        "TableName": table_name,
        "FilterExpression": "begins_with(PK, :p) AND SK = :sk",
        "ExpressionAttributeValues": {
            ":p": {"S": "RECON#STORE#"},
            ":sk": {"S": window_sk},
        },
    }
    while True:
        page = ddb_client.scan(**kwargs)
        for item in page.get("Items", []):
            row = parse_row(item)
            if row is not None:
                out[(row.store_id, row.ingredient_id)] = row
        token = page.get("LastEvaluatedKey")
        if not token:
            return out
        kwargs["ExclusiveStartKey"] = token
