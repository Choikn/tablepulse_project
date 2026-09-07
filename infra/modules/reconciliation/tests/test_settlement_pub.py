"""settlement 메시지가 Flink 파서 계약을 만족하는지 검증."""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from recon import settlement_pub

_FLINK_SRC = Path(__file__).resolve().parents[4] / "flink" / "src"


def test_build_message_shape() -> None:
    msg = settlement_pub.build_message(
        store_id="STORE-001",
        ingredient_id="ING-101",
        settled_sequence=1300,
        settled_quantity="9200.00",
        settlement_version=18,
        settled_at=datetime(2026, 9, 4, 1, 25, tzinfo=UTC).isoformat(),
        reconciliation_run_id="recon-20260904T0100-abcd1234",
    )
    assert msg["message_type"] == "inventory_settlement"
    assert isinstance(msg["settled_quantity"], str)
    assert msg["settled_sequence"] == 1300
    assert msg["settlement_version"] == 18


def test_rejects_non_positive() -> None:
    with pytest.raises(ValueError):
        settlement_pub.build_message(
            store_id="s",
            ingredient_id="i",
            settled_sequence=0,
            settled_quantity="1",
            settlement_version=1,
            settled_at="2026-09-04T01:25:00+00:00",
            reconciliation_run_id="r",
        )


def test_partition_key() -> None:
    assert settlement_pub.partition_key("STORE-001", "ING-101") == "STORE-001#ING-101"


def test_publish_puts_record() -> None:
    class FakeKinesis:
        def __init__(self) -> None:
            self.records = []

        def put_record(self, **kwargs):
            self.records.append(kwargs)
            return {"SequenceNumber": "49590338"}

    k = FakeKinesis()
    msg = settlement_pub.build_message(
        store_id="STORE-001",
        ingredient_id="ING-101",
        settled_sequence=10,
        settled_quantity="5.5",
        settlement_version=2,
        settled_at="2026-09-04T01:25:00+00:00",
        reconciliation_run_id="r",
    )
    settlement_pub.publish(k, "tablepulse-settlement-events", msg)
    rec = k.records[0]
    assert rec["StreamName"] == "tablepulse-settlement-events"
    assert rec["PartitionKey"] == "STORE-001#ING-101"
    assert json.loads(rec["Data"]) == msg


@pytest.mark.skipif(not _FLINK_SRC.is_dir(), reason="flink package not present")
def test_message_parses_with_flink_contract() -> None:
    sys.path.insert(0, str(_FLINK_SRC))
    try:
        from tablepulse_realtime.settlement import parse_settlement_record
        from tablepulse_realtime.wire import WireReject
    except ImportError:
        pytest.skip("flink package import failed")
    finally:
        sys.path.remove(str(_FLINK_SRC))

    msg = settlement_pub.build_message(
        store_id="STORE-001",
        ingredient_id="ING-101",
        settled_sequence=1300,
        settled_quantity="9200.00",
        settlement_version=18,
        settled_at="2026-09-04T01:25:00+00:00",
        reconciliation_run_id="recon-x",
    )
    parsed = parse_settlement_record(json.dumps(msg))
    assert not isinstance(parsed, WireReject)
    assert parsed.settled_sequence == 1300
    assert str(parsed.settled_quantity) == "9200.00"
    assert parsed.settlement_version == 18
