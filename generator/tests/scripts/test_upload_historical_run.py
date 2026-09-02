import json
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from botocore.exceptions import ClientError

from scripts import upload_historical_run as uploader

SEOUL = ZoneInfo("Asia/Seoul")


def test_publish_uploads_artifacts_then_completion_marker(tmp_path: Path) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    client = _FakeS3Client()
    publish_started_at = datetime(2026, 9, 2, 5, 15, tzinfo=UTC)

    result = uploader.publish_historical_run(
        run_dir=run_dir,
        bucket="tablepulse-bronze",
        client=client,
        now=lambda: publish_started_at,
    )

    assert result.events_key == "bronze/historical/historical-001/events.jsonl"
    assert result.snapshot_key == "bootstrap/historical/historical-001/snapshot.json"
    assert result.success_key == "historical/historical-001/_SUCCESS"
    assert client.calls == [
        ("head", "tablepulse-bronze", "historical/historical-001/_SUCCESS"),
        (
            "upload",
            "tablepulse-bronze",
            "bronze/historical/historical-001/events.jsonl",
        ),
        (
            "upload",
            "tablepulse-bronze",
            "bootstrap/historical/historical-001/snapshot.json",
        ),
        ("success", "tablepulse-bronze", "historical/historical-001/_SUCCESS"),
    ]
    bronze_event = json.loads(
        client.uploaded_files["bronze/historical/historical-001/events.jsonl"]
    )
    assert bronze_event == {
        "event_id": "event-1",
        "run_id": "historical-001",
        "source": "historical-generator",
        "ingested_at": "2026-09-02T05:15:00Z",
    }
    original_event = json.loads((run_dir / "events.jsonl").read_text())
    assert "ingested_at" not in original_event
    snapshot = json.loads(
        client.uploaded_files["bootstrap/historical/historical-001/snapshot.json"]
    )
    assert "ingested_at" not in snapshot


def test_events_upload_failure_does_not_create_completion_marker(
    tmp_path: Path,
) -> None:
    client = _FakeS3Client(fail_upload_at=1)

    with pytest.raises(OSError, match="upload failed"):
        uploader.publish_historical_run(
            run_dir=_completed_run(tmp_path, "historical-001"),
            bucket="tablepulse-bronze",
            client=client,
        )

    assert not [call for call in client.calls if call[0] == "success"]


def test_snapshot_upload_failure_does_not_create_completion_marker(
    tmp_path: Path,
) -> None:
    client = _FakeS3Client(fail_upload_at=2)

    with pytest.raises(OSError, match="upload failed"):
        uploader.publish_historical_run(
            run_dir=_completed_run(tmp_path, "historical-001"),
            bucket="tablepulse-bronze",
            client=client,
        )

    assert not [call for call in client.calls if call[0] == "success"]


def test_publish_rejects_incomplete_run(tmp_path: Path) -> None:
    incomplete = _completed_run(tmp_path, ".historical-001.incomplete")

    with pytest.raises(ValueError, match="incomplete"):
        uploader.publish_historical_run(
            run_dir=incomplete,
            bucket="tablepulse-bronze",
            client=_FakeS3Client(),
        )


@pytest.mark.parametrize("missing_name", ["events.jsonl", "snapshot.json"])
def test_publish_requires_both_completed_artifacts(
    tmp_path: Path, missing_name: str
) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    (run_dir / missing_name).unlink()

    with pytest.raises(FileNotFoundError, match="does not exist"):
        uploader.publish_historical_run(
            run_dir=run_dir,
            bucket="tablepulse-bronze",
            client=_FakeS3Client(),
        )


def test_publish_rejects_snapshot_run_id_mismatch(tmp_path: Path) -> None:
    run_dir = _completed_run(tmp_path, "historical-001", snapshot_run_id="other-run")

    with pytest.raises(ValueError, match="does not match"):
        uploader.publish_historical_run(
            run_dir=run_dir,
            bucket="tablepulse-bronze",
            client=_FakeS3Client(),
        )


def test_publish_rejects_events_run_id_mismatch(tmp_path: Path) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    (run_dir / "events.jsonl").write_text(
        '{"event_id":"event-1","run_id":"other-run","source":"historical-generator"}\n',
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="events run_id"):
        uploader.publish_historical_run(
            run_dir=run_dir,
            bucket="tablepulse-bronze",
            client=_FakeS3Client(),
        )


def test_publish_uses_one_ingestion_timestamp_for_the_entire_run(
    tmp_path: Path,
) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    (run_dir / "events.jsonl").write_text(
        "\n".join(
            (
                '{"event_id":"event-1","run_id":"historical-001",'
                '"source":"historical-generator"}',
                '{"event_id":"event-2","run_id":"historical-001",'
                '"source":"historical-generator"}',
            )
        )
        + "\n",
        encoding="utf-8",
    )
    client = _FakeS3Client()

    uploader.publish_historical_run(
        run_dir=run_dir,
        bucket="tablepulse-bronze",
        client=client,
        now=lambda: datetime(2026, 9, 2, 5, 15, tzinfo=UTC),
    )

    records = [
        json.loads(line)
        for line in client.uploaded_files[
            "bronze/historical/historical-001/events.jsonl"
        ].splitlines()
    ]
    assert {record["ingested_at"] for record in records} == {"2026-09-02T05:15:00Z"}


def test_publish_refuses_to_overwrite_completed_run(tmp_path: Path) -> None:
    client = _FakeS3Client(success_exists=True)

    with pytest.raises(FileExistsError, match="already published"):
        uploader.publish_historical_run(
            run_dir=_completed_run(tmp_path, "historical-001"),
            bucket="tablepulse-bronze",
            client=client,
        )

    assert [call[0] for call in client.calls] == ["head"]


def test_publish_does_not_materialize_events_file_in_memory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    events_path = run_dir / "events.jsonl"
    original_read_bytes = Path.read_bytes

    def fail_for_events(path: Path) -> bytes:
        if path == events_path:
            raise AssertionError("events.jsonl must not be materialized")
        return original_read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", fail_for_events)

    uploader.publish_historical_run(
        run_dir=run_dir,
        bucket="tablepulse-bronze",
        client=_FakeS3Client(),
    )


def test_publish_rejects_malformed_events_without_completion_marker(
    tmp_path: Path,
) -> None:
    run_dir = _completed_run(tmp_path, "historical-001")
    (run_dir / "events.jsonl").write_text("not-json\n", encoding="utf-8")
    client = _FakeS3Client()

    with pytest.raises(ValueError, match="invalid JSONL"):
        uploader.publish_historical_run(
            run_dir=run_dir,
            bucket="tablepulse-bronze",
            client=client,
        )

    assert not [call for call in client.calls if call[0] == "upload"]
    assert not [call for call in client.calls if call[0] == "success"]


class _FakeS3Client:
    def __init__(
        self,
        *,
        fail_upload_at: int | None = None,
        success_exists: bool = False,
    ):
        self.calls: list[tuple[str, str, str]] = []
        self._fail_upload_at = fail_upload_at
        self._success_exists = success_exists
        self._upload_count = 0
        self.uploaded_files: dict[str, str] = {}

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, object]:
        self.calls.append(("head", Bucket, Key))
        if self._success_exists:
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


def _completed_run(
    tmp_path: Path,
    run_id: str,
    *,
    snapshot_run_id: str | None = None,
) -> Path:
    run_dir = tmp_path / run_id
    run_dir.mkdir()
    (run_dir / "events.jsonl").write_text(
        '{"event_id":"event-1","run_id":"'
        + run_id
        + '","source":"historical-generator"}\n',
        encoding="utf-8",
    )
    (run_dir / "snapshot.json").write_text(
        json.dumps(
            {
                "snapshot_schema_version": "1.1",
                "snapshot_at": datetime(2026, 1, 1, tzinfo=SEOUL).isoformat(),
                "run_id": snapshot_run_id or run_id,
                "inventory": [],
                "pending_purchase_orders": [],
                "inventory_policies": [],
            }
        ),
        encoding="utf-8",
    )
    return run_dir
