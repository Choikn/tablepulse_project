"""Minimal writer contract shared by local output implementations."""

from __future__ import annotations

from typing import Protocol


class Writer(Protocol):
    """Writes an already-serialized payload without domain awareness."""

    def write(self, payload: bytes) -> None:
        """Write one payload."""

    def close(self) -> None:
        """Release output resources."""
