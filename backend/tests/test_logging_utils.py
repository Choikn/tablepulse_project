from __future__ import annotations

import logging
from datetime import UTC, datetime

import pytest
from backend.app.logging_utils import KstFormatter, format_kst, uvicorn_kst_log_config
from uvicorn.config import LOGGING_CONFIG


def test_format_kst_converts_utc_instant_to_kst() -> None:
    assert format_kst(datetime(2026, 9, 2, 5, 1, 14, tzinfo=UTC)) == (
        "2026-09-02T14:01:14+09:00"
    )


def test_format_kst_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        format_kst(datetime(2026, 9, 2, 5, 1, 14))


def test_kst_formatter_uses_kst_for_log_record_time() -> None:
    record = logging.LogRecord(
        "backend.test", logging.INFO, __file__, 1, "ok", (), None
    )
    record.created = datetime(2026, 9, 2, 5, 1, 14, tzinfo=UTC).timestamp()

    rendered = KstFormatter("%(asctime)s %(message)s").format(record)

    assert rendered == "2026-09-02T14:01:14.000+09:00 ok"


def test_uvicorn_log_config_uses_kst_formatter_without_uvicorn_only_options() -> None:
    config = uvicorn_kst_log_config(LOGGING_CONFIG)

    for formatter_name in ("default", "access"):
        formatter = config["formatters"][formatter_name]
        assert formatter["()"] == "backend.app.logging_utils.KstFormatter"
        assert "use_colors" not in formatter
