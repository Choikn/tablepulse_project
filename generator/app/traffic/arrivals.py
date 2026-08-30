"""Random arrival sampling shared by historical and realtime demand flows."""

import math
import random


def poisson_sample(expected_count: float, rng: random.Random) -> int:
    """Sample a Poisson arrival count without adding a numerical dependency."""
    if expected_count < 0:
        msg = "expected_count must be non-negative"
        raise ValueError(msg)
    if expected_count == 0:
        return 0

    threshold = math.exp(-expected_count)
    product = 1.0
    count = 0
    while product > threshold:
        count += 1
        product *= rng.random()
    return count - 1
