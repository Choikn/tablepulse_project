from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.core.event import EventEnvelope


def test_event_envelope_requires_timezone_aware_occurred_at() -> None:
    with pytest.raises(ValueError, match="occurred_at must include timezone"):
        EventEnvelope(
            schema_version="1.0",
            event_id="event-1",
            event_type="order_created",
            domain="restaurant",
            source="historical-generator",
            occurred_at=datetime(2026, 1, 1, 12, 0),
            run_id="run-1",
            data={},
        )


def test_event_envelope_has_only_minimal_common_metadata() -> None:
    event = EventEnvelope(
        schema_version="1.0",
        event_id="event-1",
        event_type="order_created",
        domain="restaurant",
        source="historical-generator",
        occurred_at=datetime(2026, 1, 1, 12, 0, tzinfo=ZoneInfo("Asia/Seoul")),
        run_id="run-1",
        data={"store_id": "STORE-001"},
    )

    assert not hasattr(event, "generated_at")
