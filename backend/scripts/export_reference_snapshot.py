"""Export the minimum TRE-45 Reference Snapshot from PostgreSQL to S3."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import boto3
from botocore.exceptions import ClientError
from sqlalchemy import select

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _json_default(value: object) -> str:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"unsupported JSON value: {type(value)!r}")


def _jsonl(rows: list[dict[str, object]]) -> bytes:
    text = "\n".join(
        json.dumps(
            row, ensure_ascii=False, default=_json_default, separators=(",", ":")
        )
        for row in rows
    )
    return (text + "\n").encode("utf-8") if rows else b""


def _object_exists(s3, bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = error.response.get("Error", {}).get("Code")
        if status == 404 or code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise
    return True


def _assert_snapshot_id_unused(s3, bucket: str, snapshot_id: str) -> None:
    prefix = f"reference/snapshot_id={snapshot_id}"
    keys = (
        f"{prefix}/manifest.json",
        f"{prefix}/store/data.jsonl",
        f"{prefix}/area/data.jsonl",
    )
    if any(_object_exists(s3, bucket, key) for key in keys):
        raise RuntimeError(f"reference snapshot_id already exists: {snapshot_id}")


def _publish_snapshot(
    s3,
    *,
    bucket: str,
    snapshot_id: str,
    stores: list[dict[str, object]],
    areas: list[dict[str, object]],
) -> dict[str, object]:
    """Publish datasets first and the COMPLETE manifest last."""
    _assert_snapshot_id_unused(s3, bucket, snapshot_id)
    prefix = f"reference/snapshot_id={snapshot_id}"
    s3.put_object(
        Bucket=bucket,
        Key=f"{prefix}/store/data.jsonl",
        Body=_jsonl(stores),
        ContentType="application/x-ndjson",
    )
    s3.put_object(
        Bucket=bucket,
        Key=f"{prefix}/area/data.jsonl",
        Body=_jsonl(areas),
        ContentType="application/x-ndjson",
    )
    manifest = {
        "snapshot_id": snapshot_id,
        "created_at": datetime.now(UTC).isoformat(),
        "status": "COMPLETE",
        "datasets": {"store": len(stores), "area": len(areas)},
        "source": "postgresql-master",
    }
    s3.put_object(
        Bucket=bucket,
        Key=f"{prefix}/manifest.json",
        Body=json.dumps(manifest, separators=(",", ":")).encode("utf-8"),
        ContentType="application/json",
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--region", default=None)
    args = parser.parse_args()

    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))

    from backend.app.db import DatabaseSettings, create_session_factory
    from backend.app.db_models import AreaRecord, StoreRecord

    database = DatabaseSettings.from_env()
    session_factory = create_session_factory(database.database_url)

    with session_factory() as session:
        store_query = select(StoreRecord).order_by(StoreRecord.store_id)
        stores = [
            {
                "store_id": row.store_id,
                "name": row.name,
                "area_id": row.area_id,
                "store_size": row.store_size,
                "seat_count": row.seat_count,
                "opened_at": row.opened_at,
                "is_active": row.is_active,
            }
            for row in session.scalars(store_query)
        ]
        area_query = select(AreaRecord).order_by(AreaRecord.area_id)
        areas = [
            {
                "area_id": row.area_id,
                "region": row.region,
                "district": row.district,
                "commercial_type": row.commercial_type,
            }
            for row in session.scalars(area_query)
        ]

    unresolved_area_ids = sorted(
        {str(store["area_id"]) for store in stores}
        - {str(area["area_id"]) for area in areas}
    )
    if unresolved_area_ids:
        raise RuntimeError(f"stores reference missing areas: {unresolved_area_ids}")
    if not stores or not areas:
        raise RuntimeError(
            "reference snapshot requires at least one store and one area"
        )

    s3 = boto3.client("s3", region_name=args.region)
    manifest = _publish_snapshot(
        s3,
        bucket=args.bucket,
        snapshot_id=args.snapshot_id,
        stores=stores,
        areas=areas,
    )
    print(json.dumps(manifest, ensure_ascii=False))


if __name__ == "__main__":
    main()
