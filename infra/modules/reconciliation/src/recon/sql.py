"""Athena SQL 문자열 빌더 (순수 함수).

파티션 컬럼은 ``part_event_type`` / ``part_source`` (최상위 JSON 컬럼 ``event_type``
/ ``source`` 와 이름 충돌 회피) + ``year/month/day/hour``. ``data`` 는 JSON 문자열
컬럼이라 ``json_extract_scalar`` 로 접근한다.
"""

from __future__ import annotations

from datetime import datetime


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _in_list(values: tuple[str, ...] | list[str]) -> str:
    return "(" + ", ".join(_sql_str(v) for v in values) + ")"


def _partition_predicate(partitions: list[dict[str, str]]) -> str:
    """``[{year,month,day[,hour]}, ...]`` → OR로 묶인 파티션 술어."""
    if not partitions:
        return "TRUE"
    clauses = []
    for part in partitions:
        terms = [f"{col} = {_sql_str(val)}" for col, val in part.items()]
        clauses.append("(" + " AND ".join(terms) + ")")
    return "(" + " OR ".join(clauses) + ")"


def _ts_utc(dt: datetime) -> str:
    return dt.astimezone().isoformat() if dt.tzinfo is None else dt.isoformat()


def build_count_query(
    *,
    database: str,
    table: str,
    event_types: tuple[str, ...],
    partitions: list[dict[str, str]],
    w_start: datetime,
    w_end: datetime,
) -> str:
    """윈도우 내 Bronze 레코드 수를 ``(store_id, ingredient_id)`` 별로 집계."""
    return f"""
SELECT
  json_extract_scalar(data, '$.store_id')      AS store_id,
  json_extract_scalar(data, '$.ingredient_id') AS ingredient_id,
  count(*)                                      AS raw_record_count,
  count(DISTINCT event_id)                      AS unique_event_count,
  max(try_cast(json_extract_scalar(data, '$.inventory_sequence') AS bigint)) AS max_sequence
FROM {database}.{table}
WHERE part_source = 'realtime'
  AND part_event_type IN {_in_list(event_types)}
  AND {_partition_predicate(partitions)}
  AND from_iso8601_timestamp(ingested_at) >= from_iso8601_timestamp({_sql_str(_ts_utc(w_start))})
  AND from_iso8601_timestamp(ingested_at) <  from_iso8601_timestamp({_sql_str(_ts_utc(w_end))})
GROUP BY 1, 2
""".strip()


def build_targeted_query(
    *,
    database: str,
    table: str,
    store_id: str,
    ingredient_id: str,
    partitions: list[dict[str, str]],
    after_sequence: int,
) -> str:
    """FAIL 범위 재계산용. ``inventory_sequence > after_sequence`` 를 순서대로."""
    return f"""
SELECT
  try_cast(json_extract_scalar(data, '$.inventory_sequence') AS bigint) AS inventory_sequence,
  part_event_type                                     AS event_type,
  event_id                                            AS event_id,
  json_extract_scalar(data, '$.remaining_quantity')   AS remaining_quantity,
  occurred_at                                         AS occurred_at,
  ingested_at                                         AS ingested_at
FROM {database}.{table}
WHERE part_source = 'realtime'
  AND part_event_type IN ('inventory_consumed', 'inventory_received')
  AND {_partition_predicate(partitions)}
  AND json_extract_scalar(data, '$.store_id') = {_sql_str(store_id)}
  AND json_extract_scalar(data, '$.ingredient_id') = {_sql_str(ingredient_id)}
  AND try_cast(json_extract_scalar(data, '$.inventory_sequence') AS bigint) > {int(after_sequence)}
ORDER BY inventory_sequence
""".strip()
