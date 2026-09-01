"""Small shared customer basket-selection policy."""

from __future__ import annotations

import random
from collections.abc import Callable, Sequence
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RequestedMenuItem:
    menu_id: str
    quantity: int


def choose_order_items(
    menu_ids: Sequence[str],
    weight_for: Callable[[str], float],
    rng: random.Random,
) -> tuple[RequestedMenuItem, ...]:
    """Choose a small distinct-menu basket from already available menus."""
    available = tuple(menu_ids)
    if not available:
        return ()
    desired_count = rng.choices((1, 2, 3, 4), weights=(0.55, 0.30, 0.12, 0.03), k=1)[0]
    selected: list[str] = []
    candidates = list(available)
    while candidates and len(selected) < min(desired_count, len(available)):
        weights = [weight_for(menu_id) for menu_id in candidates]
        if not any(weights):
            break
        menu_id = rng.choices(candidates, weights=weights, k=1)[0]
        selected.append(menu_id)
        candidates.remove(menu_id)
    return tuple(
        RequestedMenuItem(
            menu_id, rng.choices((1, 2, 3), weights=(0.80, 0.17, 0.03), k=1)[0]
        )
        for menu_id in selected
    )
