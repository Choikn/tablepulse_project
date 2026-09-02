import json
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from restaurant_contract.event import EventEnvelope

from app.domains.restaurant.master_data import DEFAULT_SEED_DIR
from app.domains.restaurant.snapshot import HistoricalOperationalSnapshot
from app.serializers.json import JsonSerializer
from scripts import run_historical as runner

SEOUL = ZoneInfo("Asia/Seoul")


def test_runner_streams_jsonl_in_generator_order_and_writes_matching_snapshot(
    tmp_path: Path,
) -> None:
    start_at = datetime(2026, 1, 5, 11, tzinfo=SEOUL)
    options = {
        "seed_dir": DEFAULT_SEED_DIR,
        "output_dir": tmp_path / "historical",
        "run_id": "historical-test",
        "start_at": start_at,
        "days": 1,
        "interval": timedelta(minutes=5),
        "seed": 42,
        "scenario_name": "normal",
    }

    result = runner.run_historical(**options)

    events_path = result.run_dir / "events.jsonl"
    snapshot_path = result.run_dir / "snapshot.json"
    actual_lines = events_path.read_bytes().splitlines()
    assert result.run_dir == tmp_path / "historical" / "historical-test"
    assert actual_lines
    assert result.event_count == len(actual_lines)
    documents = [json.loads(line) for line in actual_lines]
    assert all(
        set(document)
        == {
            "schema_version",
            "event_id",
            "event_type",
            "domain",
            "source",
            "occurred_at",
            "run_id",
            "data",
        }
        for document in documents
    )
    assert {document["run_id"] for document in documents} == {"historical-test"}
    assert {document["source"] for document in documents} == {"historical-generator"}
    assert [
        datetime.fromisoformat(document["occurred_at"]) for document in documents
    ] == sorted(
        datetime.fromisoformat(document["occurred_at"]) for document in documents
    )

    expected_simulator = runner._create_simulator(
        start_at=start_at,
        end_at=start_at + timedelta(days=1) - timedelta(minutes=5),
        seed=42,
        run_id="historical-test",
        scenario_name="normal",
        interval=timedelta(minutes=5),
        seed_dir=DEFAULT_SEED_DIR,
    )
    serializer = JsonSerializer()
    expected_lines = [
        serializer.serialize(event) for event in expected_simulator.generate()
    ]
    expected_snapshot = expected_simulator.final_snapshot()

    assert actual_lines == expected_lines
    assert HistoricalOperationalSnapshot.load(snapshot_path) == expected_snapshot


def test_runner_writes_each_event_before_requesting_the_next_event(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    first = _event("event-1")
    second = _event("event-2")
    writer_holder: dict[str, _SpyWriter] = {}

    class StreamingSimulator:
        def generate(self):
            yield first
            assert writer_holder["writer"].payloads == [
                JsonSerializer().serialize(first)
            ]
            yield second

        def final_snapshot(self):
            return _Snapshot()

    monkeypatch.setattr(
        runner, "_create_simulator", lambda **kwargs: StreamingSimulator()
    )
    monkeypatch.setattr(
        runner,
        "create_local_writer",
        lambda name, path: writer_holder.setdefault("writer", _SpyWriter()),
    )

    result = runner.run_historical(
        seed_dir=DEFAULT_SEED_DIR,
        output_dir=tmp_path / "historical",
        run_id="streaming-test",
        start_at=datetime(2026, 1, 5, tzinfo=SEOUL),
        days=1,
        interval=timedelta(minutes=5),
        seed=42,
        scenario_name="normal",
    )

    assert writer_holder["writer"].closed
    assert writer_holder["writer"].payloads == [
        JsonSerializer().serialize(first),
        JsonSerializer().serialize(second),
    ]
    assert (result.run_dir / "snapshot.json").read_bytes() == b"snapshot\n"


def test_runner_does_not_publish_a_completed_run_when_generation_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class FailingSimulator:
        def generate(self):
            yield _event("event-before-failure")
            raise RuntimeError("simulated generation failure")

        def final_snapshot(self):
            raise AssertionError("snapshot must not be exported after failure")

    monkeypatch.setattr(
        runner, "_create_simulator", lambda **kwargs: FailingSimulator()
    )
    output_dir = tmp_path / "historical"

    with pytest.raises(RuntimeError, match="simulated generation failure"):
        runner.run_historical(
            seed_dir=DEFAULT_SEED_DIR,
            output_dir=output_dir,
            run_id="failed-test",
            start_at=datetime(2026, 1, 5, tzinfo=SEOUL),
            days=1,
            interval=timedelta(minutes=5),
            seed=42,
            scenario_name="normal",
        )

    assert not (output_dir / "failed-test").exists()
    assert not (output_dir / ".failed-test.incomplete" / "snapshot.json").exists()


class _SpyWriter:
    def __init__(self) -> None:
        self.payloads: list[bytes] = []
        self.closed = False

    def write(self, payload: bytes) -> None:
        self.payloads.append(payload)

    def close(self) -> None:
        self.closed = True


class _Snapshot:
    def write(self, path: Path) -> None:
        path.write_bytes(b"snapshot\n")


def _event(event_id: str) -> EventEnvelope:
    return EventEnvelope(
        schema_version="1.0",
        event_id=event_id,
        event_type="order_created",
        domain="restaurant",
        source="historical-generator",
        occurred_at=datetime(2026, 1, 5, 12, tzinfo=SEOUL),
        run_id="streaming-test",
        data={
            "order_id": f"order-{event_id}",
            "store_id": "STORE-001",
            "items": [{"menu_id": "MENU-001", "quantity": 1, "unit_price": 9000}],
            "total_amount": 9000,
        },
    )
