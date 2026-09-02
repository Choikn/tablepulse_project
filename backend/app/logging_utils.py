"""KST display helpers for Backend operator-facing logs."""

from __future__ import annotations

import logging
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")


def format_kst(value: datetime) -> str:
    """Render an aware instant for operator-facing Backend output."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return value.astimezone(KST).isoformat()


class KstFormatter(logging.Formatter):
    """Render logging ``asctime`` in Korea Standard Time regardless of host TZ."""

    def formatTime(  # noqa: N802 - logging.Formatter API name
        self, record: logging.LogRecord, datefmt: str | None = None
    ) -> str:
        value = datetime.fromtimestamp(record.created, UTC).astimezone(KST)
        if datefmt:
            return value.strftime(datefmt)
        return value.isoformat(timespec="milliseconds")


def configure_console_logging(level: str) -> None:
    """Configure a standalone script's console logs in KST."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt=None,
    )
    _set_kst_formatters(logging.getLogger().handlers)


def uvicorn_kst_log_config(default_config: dict[str, Any]) -> dict[str, Any]:
    """Return Uvicorn's logging config with KST console timestamps."""
    config = deepcopy(default_config)
    for formatter_name in ("default", "access"):
        formatter = config["formatters"].get(formatter_name)
        if formatter is not None:
            formatter["()"] = "backend.app.logging_utils.KstFormatter"
            formatter.pop("use_colors", None)
    return config


def _set_kst_formatters(handlers: list[logging.Handler]) -> None:
    for handler in handlers:
        formatter = handler.formatter
        if formatter is None:
            handler.setFormatter(KstFormatter())
            continue
        handler.setFormatter(
            KstFormatter(formatter._style._fmt, datefmt=formatter.datefmt)
        )
