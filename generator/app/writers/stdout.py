"""Writer for newline-delimited serialized output on stdout."""

from __future__ import annotations

from typing import BinaryIO


class StdoutWriter:
    """Writes each serialized event as one line and flushes immediately."""

    def __init__(self, stream: BinaryIO) -> None:
        self._stream = stream

    def write(self, payload: bytes) -> None:
        self._stream.write(payload + b"\n")
        self._stream.flush()

    def close(self) -> None:
        """Stdout is owned by the process and must not be closed here."""
