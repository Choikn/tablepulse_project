"""Local writer selection for the current MVP."""

from __future__ import annotations

import sys
from pathlib import Path

from app.writers.base import Writer
from app.writers.file import FileWriter
from app.writers.stdout import StdoutWriter


def create_local_writer(name: str, log_file: Path | None) -> Writer:
    if name == "stdout":
        return StdoutWriter(sys.stdout.buffer)
    if name == "file":
        if log_file is None:
            msg = "LOG_FILE is required for the file writer"
            raise ValueError(msg)
        return FileWriter(log_file)
    msg = f"unsupported local writer: {name}"
    raise ValueError(msg)
