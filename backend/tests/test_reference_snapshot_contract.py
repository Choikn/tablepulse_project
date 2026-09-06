from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from io import BytesIO

import pytest
from backend.app.periodic_gold_lambda import _resolve_latest_reference_snapshot
from backend.scripts.export_reference_snapshot import _publish_snapshot
from botocore.exceptions import ClientError


def _not_found(key: str) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": "404", "Message": "Not Found"},
            "ResponseMetadata": {"HTTPStatusCode": 404},
        },
        f"HeadObject:{key}",
    )


class FakeS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.modified: dict[str, datetime] = {}
        self.put_order: list[str] = []

    def head_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise _not_found(Key)
        return {"ContentLength": len(self.objects[Key])}

    def put_object(self, *, Bucket, Key, Body, ContentType):
        self.objects[Key] = Body
        self.modified[Key] = datetime.now(UTC)
        self.put_order.append(Key)

    def get_object(self, *, Bucket, Key):
        return {"Body": BytesIO(self.objects[Key])}

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return self

    def paginate(self, *, Bucket, Prefix):
        yield {
            "Contents": [
                {"Key": key, "LastModified": self.modified[key]}
                for key in sorted(self.objects)
                if key.startswith(Prefix)
            ]
        }


STORES = [{"store_id": "store-1"}]
AREAS = [{"area_id": "area-1"}]


def _manifest(snapshot_id: str, *, status="COMPLETE", store=1, area=1):
    document = {
        "snapshot_id": snapshot_id,
        "source": "postgresql-master",
        "datasets": {"store": store, "area": area},
    }
    if status is not None:
        document["status"] = status
    return document


def _seed_candidate(
    s3: FakeS3,
    snapshot_id: str,
    *,
    status="COMPLETE",
    store=1,
    area=1,
    include_store=True,
    include_area=True,
    modified: datetime | None = None,
) -> None:
    prefix = f"reference/snapshot_id={snapshot_id}"
    if include_store:
        s3.objects[f"{prefix}/store/data.jsonl"] = b"{}\n"
    if include_area:
        s3.objects[f"{prefix}/area/data.jsonl"] = b"{}\n"
    key = f"{prefix}/manifest.json"
    s3.objects[key] = json.dumps(
        _manifest(snapshot_id, status=status, store=store, area=area)
    ).encode()
    for object_key in s3.objects:
        s3.modified.setdefault(object_key, modified or datetime.now(UTC))


def test_fresh_export_writes_complete_manifest_last() -> None:
    s3 = FakeS3()
    manifest = _publish_snapshot(
        s3, bucket="lake", snapshot_id="snapshot-1", stores=STORES, areas=AREAS
    )

    assert s3.put_order == [
        "reference/snapshot_id=snapshot-1/store/data.jsonl",
        "reference/snapshot_id=snapshot-1/area/data.jsonl",
        "reference/snapshot_id=snapshot-1/manifest.json",
    ]
    assert manifest["status"] == "COMPLETE"


@pytest.mark.parametrize(
    "existing",
    ["manifest.json", "store/data.jsonl", "area/data.jsonl"],
)
def test_export_rejects_reused_or_partial_snapshot(existing: str) -> None:
    s3 = FakeS3()
    key = f"reference/snapshot_id=snapshot-1/{existing}"
    s3.objects[key] = b"existing"
    s3.modified[key] = datetime.now(UTC)

    with pytest.raises(RuntimeError, match="snapshot-1"):
        _publish_snapshot(
            s3,
            bucket="lake",
            snapshot_id="snapshot-1",
            stores=STORES,
            areas=AREAS,
        )
    assert s3.put_order == []


@pytest.mark.parametrize("status", ["COMPLETE", None])
def test_resolver_accepts_complete_and_legacy_snapshots(status) -> None:
    s3 = FakeS3()
    _seed_candidate(s3, "snapshot-1", status=status)
    assert _resolve_latest_reference_snapshot(s3, "lake") == "snapshot-1"


@pytest.mark.parametrize("status", ["RUNNING", "FAILED"])
def test_resolver_rejects_non_complete_status(status: str) -> None:
    s3 = FakeS3()
    _seed_candidate(s3, "snapshot-1", status=status)
    with pytest.raises(RuntimeError, match="no completed"):
        _resolve_latest_reference_snapshot(s3, "lake")


@pytest.mark.parametrize("missing", ["store", "area"])
def test_resolver_rejects_missing_dataset_object(missing: str) -> None:
    s3 = FakeS3()
    _seed_candidate(
        s3,
        "snapshot-1",
        include_store=missing != "store",
        include_area=missing != "area",
    )
    with pytest.raises(RuntimeError, match="no completed"):
        _resolve_latest_reference_snapshot(s3, "lake")


@pytest.mark.parametrize("store,area", [(0, 1), (1, 0)])
def test_resolver_rejects_non_positive_manifest_counts(store: int, area: int) -> None:
    s3 = FakeS3()
    _seed_candidate(s3, "snapshot-1", store=store, area=area)
    with pytest.raises(RuntimeError, match="no completed"):
        _resolve_latest_reference_snapshot(s3, "lake")


def test_resolver_preserves_created_at_and_legacy_last_modified_ordering() -> None:
    s3 = FakeS3()
    old = datetime(2026, 9, 1, tzinfo=UTC)
    _seed_candidate(s3, "legacy", status=None, modified=old)
    _seed_candidate(s3, "new", status="COMPLETE", modified=old + timedelta(days=1))
    key = "reference/snapshot_id=new/manifest.json"
    document = json.loads(s3.objects[key])
    document["created_at"] = "2026-09-03T00:00:00+00:00"
    s3.objects[key] = json.dumps(document).encode()

    assert _resolve_latest_reference_snapshot(s3, "lake") == "new"
