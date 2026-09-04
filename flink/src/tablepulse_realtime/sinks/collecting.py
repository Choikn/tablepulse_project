"""결과 테이블 상태를 검증하려고 테스트가 쓰는 in-memory sink."""

from __future__ import annotations

from tablepulse_realtime.projections import ProjectionWrite


class CollectingSink:
    """:class:`ProjectionWrite` 값을 in-memory 아이템 dict에 적용한다.

    DynamoDB sink의 freshness-guard 의미를 그대로 흉내낸다: guard 속성이 저장된
    값보다 확실히 새롭지 않은 write는, 조건부 ``update_item`` 이 실패하는 것과
    똑같이 버려진다.
    """

    def __init__(self) -> None:
        # (pk, sk) -> 아이템 이미지
        self.items: dict[tuple[str, str], dict[str, object]] = {}
        self.applied: list[ProjectionWrite] = []
        self.rejected: list[ProjectionWrite] = []

    def apply(self, write: ProjectionWrite) -> bool:
        key = (write.pk, write.sk)
        if write.guard is not None:
            current = self.items.get(key)
            if current is not None:
                existing = current.get(write.guard.attr)
                if existing is not None and not _is_newer(
                    write.guard.incoming, existing
                ):
                    self.rejected.append(write)
                    return False
        self.items[key] = write.to_item()
        self.applied.append(write)
        return True

    def item(self, pk: str, sk: str) -> dict[str, object] | None:
        return self.items.get((pk, sk))

    def dataset(self, name: str) -> list[dict[str, object]]:
        return [i for i in self.items.values() if i.get("dataset") == name]


def _is_newer(incoming: object, existing: object) -> bool:
    try:
        return incoming > existing  # type: ignore[operator]
    except TypeError:
        return str(incoming) > str(existing)
