from __future__ import annotations

import sys
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

sys.modules.setdefault("boto3", SimpleNamespace())
import handler_detect  # noqa: E402


def test_scheduled_execution_uses_lagged_window(monkeypatch) -> None:
    monkeypatch.setattr(handler_detect.uuid, "uuid4", lambda: SimpleNamespace(hex="abcd1234"))
    now = datetime(2026, 9, 9, 3, 23, tzinfo=UTC)

    window, run_id = handler_detect._execution_context({}, now, 20)

    assert window == datetime(2026, 9, 9, 3, 0, tzinfo=UTC)
    assert run_id == "recon-20260909T0300-abcd1234"


def test_manual_execution_accepts_closed_aligned_demo_window() -> None:
    now = datetime(2026, 9, 9, 3, 23, tzinfo=UTC)

    window, run_id = handler_detect._execution_context(
        {
            "mode": "manual_reconciliation",
            "window_start": "2026-09-09T03:05:00Z",
            "run_id": "recon-demo-video-01",
        },
        now,
        20,
    )

    assert window == datetime(2026, 9, 9, 3, 5, tzinfo=UTC)
    assert run_id == "recon-demo-video-01"


@pytest.mark.parametrize(
    ("window_start", "run_id", "message"),
    [
        ("2026-09-09T03:06:00Z", "recon-demo-video", "aligned"),
        ("2026-09-09T03:20:00Z", "recon-demo-video", "closed"),
        ("2026-09-09T03:05:00Z", "manual-video", "run_id"),
    ],
)
def test_manual_execution_rejects_unsafe_input(
    window_start: str, run_id: str, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        handler_detect._execution_context(
            {
                "mode": "manual_reconciliation",
                "window_start": window_start,
                "run_id": run_id,
            },
            datetime(2026, 9, 9, 3, 23, tzinfo=UTC),
            20,
        )
