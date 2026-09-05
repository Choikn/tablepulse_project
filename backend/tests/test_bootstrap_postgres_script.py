from __future__ import annotations

from pathlib import Path

import pytest
from backend.scripts import bootstrap_postgres


def test_resolve_snapshot_path_uses_local_path_without_s3_uri(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    local_snapshot = tmp_path / "snapshot.json"
    monkeypatch.delenv("SNAPSHOT_S3_URI", raising=False)
    monkeypatch.setenv("SNAPSHOT_PATH", str(local_snapshot))

    path, is_downloaded = bootstrap_postgres._resolve_snapshot_path()

    assert path == local_snapshot
    assert is_downloaded is False


def test_resolve_snapshot_path_downloads_selected_s3_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    destination = tmp_path / "downloaded-snapshot.json"
    downloaded: list[tuple[str, str, Path]] = []
    monkeypatch.setenv(
        "SNAPSHOT_S3_URI",
        "s3://tablepulse-lake/bootstrap-snapshots/run_id=20260801/snapshot.json",
    )
    monkeypatch.setattr(bootstrap_postgres, "BOOTSTRAP_SNAPSHOT_PATH", destination)
    monkeypatch.setattr(
        bootstrap_postgres,
        "_download_s3_object",
        lambda bucket, key, path: downloaded.append((bucket, key, path)),
    )

    path, is_downloaded = bootstrap_postgres._resolve_snapshot_path()

    assert path == destination
    assert is_downloaded is True
    assert downloaded == [
        (
            "tablepulse-lake",
            "bootstrap-snapshots/run_id=20260801/snapshot.json",
            destination,
        )
    ]


@pytest.mark.parametrize(
    "uri",
    ["https://tablepulse-lake/snapshot.json", "s3://tablepulse-lake", "s3:///snapshot.json"],
)
def test_parse_s3_uri_rejects_invalid_locations(uri: str) -> None:
    with pytest.raises(ValueError, match="SNAPSHOT_S3_URI"):
        bootstrap_postgres._parse_s3_uri(uri)
