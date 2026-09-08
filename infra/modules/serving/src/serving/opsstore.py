"""S3 ``ops/`` JSONL 로더 (얇은 boto3 래퍼).

reconciliation는 5분 window마다 파일 1개를 쌓으므로 ``lookback_days`` 안에서도
수백 개가 된다. list → get 을 순차로 돌면 진입이 수 초씩 걸려서, key 수집만
순차로 하고 실제 ``get_object`` 는 스레드 풀로 병렬 fetch 한다.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from serving.ops import parse_jsonl

_PREFIXES = {
    "processing_run": "ops/processing_run",
    "reconciliation_result": "ops/reconciliation_result",
    "data_quality_anomaly": "ops/data_quality_anomaly",
    "settlement_history": "ops/settlement_history",
}

_PARTITION_KEYS = {
    "processing_run": "run_date",
    "reconciliation_result": "date",
    "data_quality_anomaly": "date",
    "settlement_history": "date",
}

# get_object 병렬도. Lambda vCPU(메모리에 비례) 대비 넉넉하게.
_MAX_WORKERS = 32
_BRONZE_EVENT_TYPES = (
    "order_created",
    "inventory_consumed",
    "inventory_received",
    "purchase_order_created",
)


def _dates(days: int) -> list[str]:
    today = datetime.now(UTC).date()
    return [(today - timedelta(days=d)).isoformat() for d in range(days)]


def _list_keys(
    s3, bucket: str, prefix: str, dates: list[str], *, partition_key: str = "date"
) -> list[str]:
    """(series, date) prefix 아래 모든 object key 를 순차로 수집."""
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for date in dates:
        for page in paginator.paginate(
            Bucket=bucket, Prefix=f"{prefix}/{partition_key}={date}/"
        ):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return keys


def load_ops(s3, bucket: str, *, lookback_days: int = 2) -> dict[str, list[dict]]:
    """세 계열을 최근 ``lookback_days`` 일치 로드해 {series: [docs...]} 반환."""
    out: dict[str, list[dict]] = {k: [] for k in _PREFIXES}
    dates = _dates(max(1, lookback_days))

    # 1) key 수집 (series 별로 어떤 key 가 어디 속하는지 유지)
    series_keys: dict[str, list[str]] = {
        series: _list_keys(
            s3,
            bucket,
            prefix,
            dates,
            partition_key=_PARTITION_KEYS[series],
        )
        for series, prefix in _PREFIXES.items()
    }
    key_to_series = {
        key: series for series, keys in series_keys.items() for key in keys
    }
    all_keys = list(key_to_series)
    if not all_keys:
        return out

    # 2) get_object 병렬 fetch
    def _fetch(key: str) -> tuple[str, bytes | None]:
        try:
            body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001
            return key, None
        return key, body

    workers = min(_MAX_WORKERS, len(all_keys))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for key, body in pool.map(_fetch, all_keys):
            if body is None:
                continue
            series = key_to_series[key]
            out[series].extend(parse_jsonl(body.decode("utf-8", "replace")))
    return out


def latest_bronze_object(s3, bucket: str, *, lookback_hours: int = 24) -> dict:
    """Return the latest realtime Bronze object as a read-only delivery proof."""
    now = datetime.now(UTC)
    cutoff = now - timedelta(hours=lookback_hours)
    kst = now.astimezone(ZoneInfo("Asia/Seoul"))
    dates = {kst.date(), (kst - timedelta(days=1)).date()}
    latest: dict | None = None
    paginator = s3.get_paginator("list_objects_v2")
    for event_type in _BRONZE_EVENT_TYPES:
        for day in dates:
            prefix = (
                f"bronze/event_type={event_type}/source=realtime/"
                f"year={day:%Y}/month={day:%m}/day={day:%d}/"
            )
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    modified = obj.get("LastModified")
                    if modified is None or modified < cutoff:
                        continue
                    if latest is None or modified > latest["last_modified"]:
                        latest = {
                            "key": obj["Key"],
                            "size_bytes": int(obj.get("Size", 0)),
                            "last_modified": modified,
                        }
    if latest is None:
        return {
            "status": "unknown",
            "lookback_hours": lookback_hours,
            "last_object_at": None,
            "last_object_key": None,
            "last_object_size_bytes": None,
        }
    return {
        "status": "healthy",
        "lookback_hours": lookback_hours,
        "last_object_at": latest["last_modified"].astimezone(UTC).isoformat(),
        "last_object_key": latest["key"],
        "last_object_size_bytes": latest["size_bytes"],
    }
