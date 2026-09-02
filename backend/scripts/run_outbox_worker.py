"""Run the PostgreSQL transactional outbox worker outside the FastAPI process."""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def main() -> None:
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))
    from backend.app.db import DatabaseSettings, create_session_factory
    from backend.app.events import FileEventPublisher, InMemoryEventPublisher
    from backend.app.logging_utils import configure_console_logging
    from backend.app.outbox_worker import OutboxWorker

    parser = argparse.ArgumentParser(description="Dispatch PostgreSQL outbox rows")
    parser.add_argument(
        "--once", action="store_true", help="Dispatch one batch then exit"
    )
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--poll-interval", type=float, default=1.0)
    args = parser.parse_args()
    if args.batch_size <= 0 or args.poll_interval <= 0:
        parser.error("batch-size and poll-interval must be positive")

    configure_console_logging(os.getenv("LOG_LEVEL", "INFO"))
    publisher_kind = os.getenv("EVENT_PUBLISHER", "file")
    if publisher_kind == "file":
        event_log_file = os.getenv("EVENT_LOG_FILE")
        if not event_log_file:
            parser.error("EVENT_LOG_FILE is required when EVENT_PUBLISHER=file")
        publisher = FileEventPublisher(Path(event_log_file))
    elif publisher_kind == "memory":
        publisher = InMemoryEventPublisher()
    else:
        parser.error("EVENT_PUBLISHER must be 'file' or 'memory'")

    worker = OutboxWorker(
        create_session_factory(DatabaseSettings.from_env().database_url),
        publisher,
        worker_id=os.getenv("OUTBOX_WORKER_ID"),
    )
    if args.once:
        result = worker.dispatch_once(args.batch_size)
        print(
            f"claimed={result.claimed} published={result.published} "
            f"failed={result.failed}"
        )
        return
    while True:
        worker.dispatch_once(args.batch_size)
        time.sleep(args.poll_interval)


if __name__ == "__main__":
    main()
