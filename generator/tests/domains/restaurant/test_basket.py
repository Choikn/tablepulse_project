import random

from app.domains.restaurant.basket import choose_order_items


def test_basket_uses_available_distinct_menus_and_is_reproducible() -> None:
    def choose(seed: int):
        return choose_order_items(
            ("MENU-001", "MENU-002"),
            lambda menu_id: 1.0 if menu_id == "MENU-001" else 0.5,
            random.Random(seed),
        )

    first = choose(42)

    assert first == choose(42)
    assert 1 <= len(first) <= 2
    assert len({item.menu_id for item in first}) == len(first)
    assert all(item.quantity in (1, 2, 3) for item in first)
