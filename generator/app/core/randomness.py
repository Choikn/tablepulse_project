"""Stable random-stream derivation for optional simulator concerns."""

from __future__ import annotations

import hashlib
import random


def derived_random(seed: int | None, stream_name: str) -> random.Random:
    """Create an independent deterministic stream when a root seed is supplied."""
    if seed is None:
        return random.Random()
    source = f"{seed}:{stream_name}".encode()
    derived_seed = int.from_bytes(hashlib.sha256(source).digest(), "big")
    return random.Random(derived_seed)
