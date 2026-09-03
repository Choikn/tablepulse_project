import json
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from botocore.exceptions import ClientError

from scripts import upload_historical_run as uploader

SEOUL = ZoneInfo("Asia/Seoul")


def test_publish_partitions_events_and_separates_snapshot(tmp_path: Path) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    _write_events(
        run_dir,
        [
            _event("event-1", "historical-001", "order_created", "2026-01-05T12:00:00+09:00"),
            _event("event-2", "historical-001", "inventory_consumed", "2026-01-05T13:00:00+09:00"),
            _event("event-3", "historical-001", "order_created", "2026-01-06T09:00:00+09:00"),
        ],
    )
    client = _FakeS3Client()

    result = uploader.publish_historical_run(
        run_dir=run_dir,
        bucket="tablepulse-lake",
        client=client,
        now=lambda: datetime(2026, 9, 2, 5, 15, tzinfo=UTC),
    )

    assert result.event_count == 3
    assert set(result.events_keys) == {
        "bronze/historical/run_id=historical-001/event_type=order_created/year=2026/month=01/day=05/part-00000.jsonl",
        "bronze/historical/run_id=historical-001/event_type=inventory_consumed/year=2026/month=01/day=05/part-00000.jsonl",
        "bronze/historical/run_id=historical-001/event_type=order_created/year=2026/month=01/day=06/part-00000.jsonl",
    }
    assert result.snapshot_key == "bootstrap-snapshots/run_id=historical-001/snapshot.json"
    assert result.success_key == "bronze/historical/run_id=historical-001/_SUCCESS"

    uploaded_events = []
    for key in result.events_keys:
        uploaded_events.extend(
            json.loads(line) for line in client.uploaded_files[key].splitlines()
        )
    assert {event["ingested_at"] for event in uploaded_events} == {
        "2026-09-02T05:15:00Z"
    }
    assert "ingested_at" not in json.loads((run_dir / "events.jsonl").read_text().splitlines()[0])
    assert "ingested_at" not in json.loads(client.uploaded_files[result.snapshot_key])
    assert client.calls[-1] == ("success", "tablepulse-lake", result.success_key)


def test_publish_chunks_each_partition_without_event_level_puts(tmp_path: Path) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    _write_events(
        run_dir,
        [
            _event(f"event-{i}", "historical-001", "order_created", "2026-01-05T12:00:00+09:00")
            for i in range(5)
        ],
    )
    client = _FakeS3Client()

    result = uploader.publish_historical_run(
        run_dir=run_dir,
        bucket="tablepulse-lake",
        client=client,
        chunk_records=2,
    )

    assert result.event_count == 5
    assert len(result.events_keys) == 3
    assert [key.rsplit("/", 1)[-1] for key in result.events_keys] == [
        "part-00000.jsonl",
        "part-00001.jsonl",
        "part-00002.jsonl",
    ]
    assert not [call for call in client.calls if call[0] == "put-event"]


def test_publish_refuses_existing_run_prefix(tmp_path: Path) -> None:
    client = _FakeS3Client(existing_prefix=True)

    with pytest.raises(FileExistsError, match="already published"):
        uploader.publish_historical_run(
            run_dir=_completed_run(tmp_path, "historical-001"),
            bucket="tablepulse-lake",
            client=client,
        )

    assert not [call for call in client.calls if call[0] == "upload"]


def test_publish_refuses_existing_snapshot(tmp_path: Path) -> None:
    client = _FakeS3Client(existing_snapshot=True)

    with pytest.raises(FileExistsError, match="snapshot is already published"):
        uploader.publish_historical_run(
            run_dir=_completed_run(tmp_path, "historical-001"),
            bucket="tablepulse-lake",
            client=client,
        )


def test_publish_rejects_incomplete_run(tmp_path: Path) -> None:
    incomplete = _completed_run(tmp_path, ".historical-001.incomplete")
    with pytest.raises(ValueError, match="incomplete"):
        uploader.publish_historical_run(
            run_dir=incomplete, bucket="tablepulse-lake", client=_FakeS3Client()
        )


def test_publish_rejects_event_run_id_mismatch(tmp_path: Path) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    _write_events(
        run_dir,
        [_event("event-1", "other-run", "order_created", "2026-01-05T12:00:00+09:00")],
    )
    with pytest.raises(ValueError, match="events run_id"):
        uploader.publish_historical_run(
            run_dir=run_dir, bucket="tablepulse-lake", client=_FakeS3Client()
        )


def test_publish_rejects_malformed_partition_fields(tmp_path: Path) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    bad = _event("event-1", "historical-001", "order_created", "not-a-date")
    _write_events(run_dir, [bad])

    with pytest.raises(ValueError, match="occurred_at"):
        uploader.publish_historical_run(
            run_dir=run_dir, bucket="tablepulse-lake", client=_FakeS3Client()
        )


def test_publish_failure_does_not_create_success_marker(tmp_path: Path) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    _write_events(
        run_dir,
        [_event("event-1", "historical-001", "order_created", "2026-01-05T12:00:00+09:00")],
    )
    client = _FakeS3Client(fail_upload_at=1)

    with pytest.raises(OSError, match="upload failed"):
        uploader.publish_historical_run(
            run_dir=run_dir, bucket="tablepulse-lake", client=client
        )

    assert not [call for call in client.calls if call[0] == "success"]


class _FakeS3Client:
    def __init__(
        self,
        *,
        fail_upload_at: int | None = None,
        existing_prefix: bool = False,
        existing_snapshot: bool = False,
    ) -> None:
        self.calls: list[tuple[str, str, str]] = []
        self.uploaded_files: dict[str, str] = {}
        self._fail_upload_at = fail_upload_at
        self._upload_count = 0
        self._existing_prefix = existing_prefix
        self._existing_snapshot = existing_snapshot

    def list_objects_v2(self, *, Bucket: str, Prefix: str, MaxKeys: int) -> dict[str, object]:
        assert MaxKeys == 1
        self.calls.append(("list", Bucket, Prefix))
        return {"KeyCount": 1, "Contents": [{"Key": Prefix + "existing"}]} if self._existing_prefix else {"KeyCount": 0}

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, object]:
        self.calls.append(("head", Bucket, Key))
        if self._existing_snapshot:
            return {}
        raise ClientError({"Error": {"Code": "404"}}, "HeadObject")

    def upload_file(self, Filename: str, Bucket: str, Key: str) -> None:
        self._upload_count += 1
        self.calls.append(("upload", Bucket, Key))
        if self._upload_count == self._fail_upload_at:
            raise OSError("upload failed")
        self.uploaded_files[Key] = Path(Filename).read_text(encoding="utf-8")

    def put_object(self, *, Bucket: str, Key: str, Body: bytes) -> dict[str, object]:
        assert Body == b""
        self.calls.append(("success", Bucket, Key))
        return {}


def _event(
    event_id: str, run_id: str, event_type: str, occurred_at: str
) -> dict[str, object]:
    return {
        "schema_version": "1.0",
        "event_id": event_id,
        "event_type": event_type,
        "domain": "restaurant",
        "source": "historical-generator",
        "occurred_at": occurred_at,
        "run_id": run_id,
        "data": {},
    }


def _write_events(run_dir: Path, events: list[dict[str, object]]) -> None:
    (run_dir / "events.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
    )


def _completed_run(tmp_path: Path, run_id: str) -> Path:
    run_dir = tmp_path / run_id
    run_dir.mkdir()
    _write_events(
        run_dir,
        [_event("event-1", run_id, "order_created", "2026-01-05T12:00:00+09:00")],
    )
    (run_dir / "snapshot.json").write_text(
        json.dumps(
            {
                "snapshot_schema_version": "1.1",
                "snapshot_at": datetime(2026, 1, 1, tzinfo=SEOUL).isoformat(),
                "run_id": run_id,
                "inventory": [],
                "pending_purchase_orders": [],
                "inventory_policies": [],
            }
        ),
        encoding="utf-8",
    )
    return run_dir
