"""PostgreSQL lease-based transactional outbox delivery worker."""

from __future__ import annotations

import logging
import os
import socket
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from backend.app.db_models import OutboxEventRecord
from backend.app.events import EventPublisher
from backend.app.logging_utils import format_kst
from restaurant_contract.event import EventEnvelope
from sqlalchemy import or_, select
from sqlalchemy.orm import Session, sessionmaker

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ClaimedOutboxEvent:
    outbox_id: object
    event_id: str
    payload: dict[str, object]


@dataclass(frozen=True, slots=True)
class DispatchResult:
    claimed: int
    published: int
    failed: int


class OutboxWorker:
    """Claim leased rows, deliver through EventPublisher, then update delivery State."""

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        publisher: EventPublisher,
        *,
        worker_id: str | None = None,
        now: Callable[[], datetime] | None = None,
        lease_duration: timedelta = timedelta(seconds=30),
        retry_base: timedelta = timedelta(seconds=1),
        retry_max: timedelta = timedelta(seconds=60),
    ) -> None:
        self._session_factory = session_factory
        self._publisher = publisher
        self._worker_id = worker_id or _default_worker_id()
        self._now = now or (lambda: datetime.now(UTC))
        self._lease_duration = lease_duration
        self._retry_base = retry_base
        self._retry_max = retry_max

    def dispatch_once(self, batch_size: int = 100) -> DispatchResult:
        """Claim and deliver at most one batch without holding DB locks on publish."""
        claimed = self.claim_pending(batch_size)
        published = 0
        failed = 0
        for event in claimed:
            try:
                envelope = event_envelope_from_payload(event.payload)
                # The outbox payload stays canonical.  This timestamp is created
                # only when the Worker builds the outgoing Data Platform record.
                self._publisher.publish((envelope,), ingested_at=self._now())
            except Exception as error:
                self._mark_failure(event.outbox_id, error)
                failed += 1
                continue
            if self._mark_success(event.outbox_id):
                published += 1
        LOGGER.info(
            "outbox dispatch worker=%s claimed=%s published=%s failed=%s",
            self._worker_id,
            len(claimed),
            published,
            failed,
        )
        return DispatchResult(len(claimed), published, failed)

    def claim_pending(self, batch_size: int) -> tuple[ClaimedOutboxEvent, ...]:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        now = self._now()
        with self._session_factory.begin() as session:
            rows = session.scalars(
                select(OutboxEventRecord)
                .where(
                    OutboxEventRecord.published_at.is_(None),
                    OutboxEventRecord.available_at <= now,
                    or_(
                        OutboxEventRecord.locked_until.is_(None),
                        OutboxEventRecord.locked_until < now,
                    ),
                )
                .order_by(OutboxEventRecord.created_at, OutboxEventRecord.event_id)
                .limit(batch_size)
                .with_for_update(skip_locked=True)
            ).all()
            locked_until = now + self._lease_duration
            for row in rows:
                row.locked_by = self._worker_id
                row.locked_until = locked_until
            return tuple(
                ClaimedOutboxEvent(row.outbox_id, row.event_id, dict(row.payload))
                for row in rows
            )

    def _mark_success(self, outbox_id: object) -> bool:
        now = self._now()
        try:
            with self._session_factory.begin() as session:
                row = session.scalar(
                    select(OutboxEventRecord)
                    .where(OutboxEventRecord.outbox_id == outbox_id)
                    .with_for_update()
                )
                if not self._is_owned_active_lease(row, now):
                    return False
                row.published_at = now
                row.locked_by = None
                row.locked_until = None
                row.last_error = None
                return True
        except Exception:
            # The event may have reached the publisher, but its success mark did not.
            # Keep the lease untouched so expiry causes an at-least-once redelivery.
            LOGGER.exception("outbox success mark failed worker=%s", self._worker_id)
            return False

    def _mark_failure(self, outbox_id: object, error: Exception) -> None:
        now = self._now()
        try:
            with self._session_factory.begin() as session:
                row = session.scalar(
                    select(OutboxEventRecord)
                    .where(OutboxEventRecord.outbox_id == outbox_id)
                    .with_for_update()
                )
                if not self._is_owned_active_lease(row, now):
                    return
                next_attempt = row.attempt_count + 1
                row.attempt_count = next_attempt
                row.available_at = now + self._retry_delay(next_attempt)
                row.locked_by = None
                row.locked_until = None
                row.last_error = f"{type(error).__name__}: {error}"
                LOGGER.warning(
                    (
                        "outbox publish failed worker=%s event_id=%s "
                        "attempt=%s retry_at=%s"
                    ),
                    self._worker_id,
                    row.event_id,
                    next_attempt,
                    format_kst(row.available_at),
                )
        except Exception:
            LOGGER.exception("outbox failure mark failed worker=%s", self._worker_id)

    def _retry_delay(self, failure_count: int) -> timedelta:
        seconds = min(
            self._retry_base.total_seconds() * (2 ** (failure_count - 1)),
            self._retry_max.total_seconds(),
        )
        return timedelta(seconds=seconds)

    def _is_owned_active_lease(
        self, row: OutboxEventRecord | None, now: datetime
    ) -> bool:
        return (
            row is not None
            and row.published_at is None
            and row.locked_by == self._worker_id
            and row.locked_until is not None
            and row.locked_until >= now
        )


def event_envelope_from_payload(payload: Mapping[str, object]) -> EventEnvelope:
    """Rehydrate an already-normalized outbox document without domain lookups."""
    data = payload.get("data")
    if not isinstance(data, Mapping):
        raise ValueError("outbox payload data must be an object")
    event_type = _required_string(payload, "event_type")
    restored_data = dict(data)
    for field_name in _DECIMAL_FIELDS.get(event_type, ()):
        restored_data[field_name] = Decimal(_required_string(restored_data, field_name))
    for field_name in _TIMESTAMP_FIELDS.get(event_type, ()):
        restored_data[field_name] = _aware_datetime(
            _required_string(restored_data, field_name), field_name
        )
    return EventEnvelope(
        _required_string(payload, "schema_version"),
        _required_string(payload, "event_id"),
        event_type,
        _required_string(payload, "domain"),
        _required_string(payload, "source"),
        _aware_datetime(_required_string(payload, "occurred_at"), "occurred_at"),
        _required_string(payload, "run_id"),
        restored_data,
    )


_DECIMAL_FIELDS: dict[str, tuple[str, ...]] = {
    "inventory_consumed": ("consumed_quantity", "remaining_quantity"),
    "purchase_order_created": ("ordered_quantity",),
    "inventory_received": ("received_quantity", "remaining_quantity"),
}
_TIMESTAMP_FIELDS: dict[str, tuple[str, ...]] = {
    "purchase_order_created": ("expected_at",),
}


def _required_string(payload: Mapping[str, object], field_name: str) -> str:
    value = payload.get(field_name)
    if not isinstance(value, str) or not value:
        raise ValueError(f"outbox payload {field_name} must be a non-empty string")
    return value


def _aware_datetime(value: str, field_name: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"outbox payload {field_name} must be timezone-aware")
    return parsed


def _default_worker_id() -> str:
    return f"outbox-{socket.gethostname()}-{os.getpid()}-{uuid4()}"
