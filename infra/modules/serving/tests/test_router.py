from __future__ import annotations

from serving import router


def test_parse_intent_point_inventory() -> None:
    out = router.parse_intent('{"type":"point","metric":"inventory","ingredient_hint":"닭"}')
    assert out == {"type": "point", "metric": "inventory", "ingredient_hint": "닭"}


def test_parse_intent_strips_codefence_and_chatter() -> None:
    raw = "네, 여기요:\n```json\n{\"type\":\"point\",\"metric\":\"today_sales\"}\n```"
    out = router.parse_intent(raw)
    assert out["type"] == "point"
    assert out["metric"] == "today_sales"


def test_parse_intent_unknown_metric_falls_back() -> None:
    out = router.parse_intent('{"type":"point","metric":"weather"}')
    assert out["metric"] == "inventory"


def test_parse_intent_analytics_known_template() -> None:
    out = router.parse_intent('{"type":"analytics","template":"orders_by_hour_today"}')
    assert out == {"type": "analytics", "template": "orders_by_hour_today"}


def test_parse_intent_analytics_unknown_template_falls_back_to_point() -> None:
    out = router.parse_intent('{"type":"analytics","template":"nope"}')
    assert out["type"] == "point"


def test_parse_intent_garbage_is_safe_default() -> None:
    out = router.parse_intent("완전 헛소리")
    assert out == {"type": "point", "metric": "inventory", "ingredient_hint": ""}


def test_render_template_sanitizes_store_id() -> None:
    sql = router.render_template(
        "ingredient_consumption_today",
        db="tablepulse_dev_lake",
        store_id="STORE-001'; DROP TABLE x;--",
        y="2026",
        m="09",
        d="06",
    )
    # 영숫자/하이픈만 남음 → 작은따옴표가 제거돼 문자열 리터럴을 탈출할 수 없음
    assert "= 'STORE-001DROPTABLEx--'" in sql
    assert "'STORE-001'" not in sql  # 원본 따옴표가 그대로 들어가지 않음
    assert "; DROP" not in sql
    assert "year = '2026'" in sql
