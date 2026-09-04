"""event_id 단위 중복 제거.

Outbox 전달은 at-least-once라 같은 ``event_id`` 가 두 번 이상 도착할 수 있다.
job 안에서는 ``event_id`` 로 keyed된 stage이며 state TTL이 붙은
``ValueState[bool]`` 로 뒷받침된다. 아래 순수 클래스는 keyed process function이
위임하는 대상이자 테스트가 구동하는 대상이다.
"""

from __future__ import annotations


class EventIdDedup:
    """이미 전달된 ``event_id`` 값을 추적한다."""

    def __init__(self) -> None:
        self._seen: set[str] = set()
        self.duplicate_count = 0

    def is_duplicate(self, event_id: str) -> bool:
        """재도착이면 ``True``. 첫 도착은 기록하고 통과시킨다."""
        if event_id in self._seen:
            self.duplicate_count += 1
            return True
        self._seen.add(event_id)
        return False

    def seen_count(self) -> int:
        return len(self._seen)
