"""D7-F PostgreSQL outbox worker delivery and lease tests."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, timedelta
from threading import Barrier

import pytest
from backend.app.db_models import OutboxEventRecord
from backend.app.events import FileEventPublisher, InMemoryEventPublisher
from backend.app.outbox_worker import OutboxWorker
from restaurant_contract.event import EventEnvelope
from restaurant_contract.validator import restaurant_contract
from sqlalchemy import select

pytestmark = pytest.mark.postgres


def test_outbox_worker_publishes_pending_event_once(
    postgres_session_factory, fixed_now
) -> None:
    event = _insert_pending_order_event(postgres_session_factory, fixed_now)
    publisher = InMemoryEventPublisher()
    worker = _worker(postgres_session_factory, publisher, fixed_now, "worker-one")

    first = worker.dispatch_once()
    second = worker.dispatch_once()

    assert (first.claimed, first.published, first.failed) == (1, 1, 0)
    assert (second.claimed, second.published, second.failed) == (0, 0, 0)
    assert [published.event_id for published in publisher.events] == [event.event_id]
    row = _outbox_row(postgres_session_factory, event.event_id)
    assert row.published_at == fixed_now
    assert row.last_error is None
    assert row.locked_by is None
    assert row.locked_until is None
    assert row.attempt_count == 0


def test_outbox_worker_retry_keeps_event_identity_and_uses_backoff(
    postgres_session_factory, fixed_now
) -> None:
    event = _insert_pending_order_event(postgres_session_factory, fixed_now)
    publisher = _FailOncePublisher()
    first_worker = _worker(
        postgres_session_factory,
        publisher,
        fixed_now,
        "worker-retry",
    )

    first = first_worker.dispatch_once()

    assert (first.claimed, first.published, first.failed) == (1, 0, 1)
    failed_row = _outbox_row(postgres_session_factory, event.event_id)
    assert failed_row.published_at is None
    assert failed_row.attempt_count == 1
    assert failed_row.available_at == fixed_now + timedelta(seconds=1)
    assert failed_row.last_error == "OSError: first publish fails"
    assert failed_row.locked_by is None

    retry_worker = _worker(
        postgres_session_factory,
        publisher,
        fixed_now + timedelta(seconds=1),
        "worker-retry",
    )
    retry = retry_worker.dispatch_once()

    assert (retry.claimed, retry.published, retry.failed) == (1, 1, 0)
    assert [published.event_id for published in publisher.events] == [event.event_id]
    assert publisher.ingested_at_attempts == [
        fixed_now,
        fixed_now + timedelta(seconds=1),
    ]
    retried_row = _outbox_row(postgres_session_factory, event.event_id)
    assert retried_row.published_at == fixed_now + timedelta(seconds=1)
    assert retried_row.attempt_count == 1


def test_outbox_worker_redelivers_after_publish_before_success_mark_crash(
    postgres_session_factory, fixed_now, monkeypatch
) -> None:
    event = _insert_pending_order_event(postgres_session_factory, fixed_now)
    first_publisher = InMemoryEventPublisher()
    first_worker = _worker(
        postgres_session_factory,
        first_publisher,
        fixed_now,
        "worker-crashed",
    )
    monkeypatch.setattr(first_worker, "_mark_success", lambda outbox_id: False)

    first = first_worker.dispatch_once()

    assert (first.claimed, first.published, first.failed) == (1, 0, 0)
    assert [published.event_id for published in first_publisher.events] == [
        event.event_id
    ]
    claimed_row = _outbox_row(postgres_session_factory, event.event_id)
    assert claimed_row.published_at is None
    assert claimed_row.locked_by == "worker-crashed"
    assert claimed_row.locked_until == fixed_now + timedelta(seconds=30)

    second_publisher = InMemoryEventPublisher()
    recovery_worker = _worker(
        postgres_session_factory,
        second_publisher,
        fixed_now + timedelta(seconds=31),
        "worker-recovered",
    )
    recovered = recovery_worker.dispatch_once()

    assert (recovered.claimed, recovered.published, recovered.failed) == (1, 1, 0)
    assert [published.event_id for published in second_publisher.events] == [
        event.event_id
    ]
    assert _outbox_row(postgres_session_factory, event.event_id).published_at == (
        fixed_now + timedelta(seconds=31)
    )


def test_outbox_worker_lease_expiry_allows_crashed_claim_recovery(
    postgres_session_factory, fixed_now
) -> None:
    event = _insert_pending_order_event(postgres_session_factory, fixed_now)
    first_worker = _worker(
        postgres_session_factory,
        InMemoryEventPublisher(),
        fixed_now,
        "worker-claim-only",
    )

    claimed = first_worker.claim_pending(1)

    assert [item.event_id for item in claimed] == [event.event_id]
    before_expiry = _worker(
        postgres_session_factory,
        InMemoryEventPublisher(),
        fixed_now + timedelta(seconds=29),
        "worker-before-expiry",
    )
    assert before_expiry.claim_pending(1) == ()

    publisher = InMemoryEventPublisher()
    after_expiry = _worker(
        postgres_session_factory,
        publisher,
        fixed_now + timedelta(seconds=31),
        "worker-after-expiry",
    )
    result = after_expiry.dispatch_once()

    assert (result.claimed, result.published, result.failed) == (1, 1, 0)
    assert [published.event_id for published in publisher.events] == [event.event_id]


def test_outbox_worker_concurrent_claims_do_not_duplicate_publish(
    postgres_session_factory, fixed_now
) -> None:
    event = _insert_pending_order_event(postgres_session_factory, fixed_now)
    publisher_one = InMemoryEventPublisher()
    publisher_two = InMemoryEventPublisher()
    worker_one = _worker(postgres_session_factory, publisher_one, fixed_now, "worker-a")
    worker_two = _worker(postgres_session_factory, publisher_two, fixed_now, "worker-b")
    barrier = Barrier(2)

    def dispatch(worker: OutboxWorker):
        barrier.wait()
        return worker.dispatch_once()

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = [
            future.result()
            for future in (
                executor.submit(dispatch, worker_one),
                executor.submit(dispatch, worker_two),
            )
        ]

    assert sum(result.published for result in results) == 1
    assert [
        event.event_id for event in (*publisher_one.events, *publisher_two.events)
    ] == [event.event_id]
    assert (
        _outbox_row(postgres_session_factory, event.event_id).published_at == fixed_now
    )


def test_outbox_worker_handles_corrupt_payload_without_stopping(
    postgres_session_factory, fixed_now
) -> None:
    event = _insert_pending_order_event(
        postgres_session_factory,
        fixed_now,
        payload={"event_id": "broken"},
    )
    worker = _worker(
        postgres_session_factory, InMemoryEventPublisher(), fixed_now, "worker-bad"
    )

    result = worker.dispatch_once()

    assert (result.claimed, result.published, result.failed) == (1, 0, 1)
    row = _outbox_row(postgres_session_factory, event.event_id)
    assert row.published_at is None
    assert row.attempt_count == 1
    assert row.available_at == fixed_now + timedelta(seconds=1)
    assert row.last_error is not None


def test_outbox_worker_file_publisher_writes_canonical_jsonl(
    postgres_session_factory, fixed_now, tmp_path
) -> None:
    event = _insert_pending_order_event(postgres_session_factory, fixed_now)
    output = tmp_path / "outbox-events.jsonl"
    worker = _worker(
        postgres_session_factory,
        FileEventPublisher(output),
        fixed_now,
        "worker-file",
    )

    result = worker.dispatch_once()

    assert (result.claimed, result.published, result.failed) == (1, 1, 0)
    documents = [json.loads(line) for line in output.read_text().splitlines()]
    assert [document["event_id"] for document in documents] == [event.event_id]
    assert [document["source"] for document in documents] == ["backend"]
    assert [document["occurred_at"] for document in documents] == [
        fixed_now.isoformat()
    ]
    assert [document["ingested_at"] for document in documents] == [
        fixed_now.astimezone(UTC).isoformat().replace("+00:00", "Z")
    ]
    assert (
        "ingested_at"
        not in _outbox_row(postgres_session_factory, event.event_id).payload
    )


def _worker(postgres_session_factory, publisher, now, worker_id: str) -> OutboxWorker:
    return OutboxWorker(
        postgres_session_factory,
        publisher,
        worker_id=worker_id,
        now=lambda: now,
    )


def _insert_pending_order_event(
    session_factory,
    occurred_at,
    *,
    payload: dict[str, object] | None = None,
) -> EventEnvelope:
    event = EventEnvelope(
        "1.0",
        f"event-{occurred_at.timestamp()}-{id(payload)}",
        "order_created",
        "restaurant",
        "backend",
        occurred_at,
        "backend-test",
        {
            "order_id": "ORDER-001",
            "store_id": "STORE-001",
            "items": [{"menu_id": "MENU-001", "quantity": 1, "unit_price": 9000}],
            "total_amount": 9000,
        },
    )
    document = payload or restaurant_contract().normalize(event)
    with session_factory.begin() as session:
        session.add(
            OutboxEventRecord(
                event_id=event.event_id,
                event_type="order_created",
                aggregate_type="ORDER",
                aggregate_id="ORDER-001",
                payload=document,
                created_at=occurred_at,
                published_at=None,
                attempt_count=0,
                available_at=occurred_at,
            )
        )
    return event


def _outbox_row(session_factory, event_id: str) -> OutboxEventRecord:
    with session_factory() as session:
        row = session.scalar(
            select(OutboxEventRecord).where(OutboxEventRecord.event_id == event_id)
        )
    assert row is not None
    return row


class _FailOncePublisher:
    def __init__(self) -> None:
        self._failed = False
        self.events: list[EventEnvelope] = []
        self.ingested_at_attempts = []

    def publish(
        self,
        events: tuple[EventEnvelope, ...],
        *,
        ingested_at=None,
    ) -> None:
        self.ingested_at_attempts.append(ingested_at)
        if not self._failed:
            self._failed = True
            raise OSError("first publish fails")
        self.events.extend(events)
