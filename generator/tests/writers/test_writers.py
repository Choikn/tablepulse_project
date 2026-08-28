from io import BytesIO

from app.writers.file import FileWriter
from app.writers.kinesis import KinesisWriter
from app.writers.stdout import StdoutWriter


def test_stdout_writer_writes_serialized_payload_as_one_line() -> None:
    stream = BytesIO()
    writer = StdoutWriter(stream)

    writer.write(b'{"event_id":"001"}')
    writer.close()

    assert stream.getvalue() == b'{"event_id":"001"}\n'


def test_file_writer_appends_serialized_payloads(tmp_path) -> None:
    path = tmp_path / "events.jsonl"
    writer = FileWriter(path)
    writer.write(b'{"event_id":"001"}')
    writer.write(b'{"event_id":"002"}')
    writer.close()

    assert path.read_bytes() == b'{"event_id":"001"}\n{"event_id":"002"}\n'


def test_kinesis_writer_uses_supplied_partition_key_without_event_access() -> None:
    class FakeKinesisClient:
        def __init__(self) -> None:
            self.calls: list[dict[str, object]] = []

        def put_record(self, **kwargs: object) -> object:
            self.calls.append(kwargs)
            return {"SequenceNumber": "1"}

    client = FakeKinesisClient()
    writer = KinesisWriter(client, "restaurant-events")

    writer.write(b'{"event_id":"001"}', "STORE-001")

    assert client.calls == [
        {
            "StreamName": "restaurant-events",
            "Data": b'{"event_id":"001"}',
            "PartitionKey": "STORE-001",
        }
    ]
