"""Append-only file writer for newline-delimited serialized output."""

from __future__ import annotations

from pathlib import Path


class FileWriter:
    """Owns an append-binary file handle for JSONL-style payloads."""

    def __init__(self, path: Path) -> None:
        self._file = path.open("ab")

    def write(self, payload: bytes) -> None:
        self._file.write(payload + b"\n")
        self._file.flush()

    def close(self) -> None:
        self._file.close()
