from __future__ import annotations

import json
from datetime import UTC, datetime

from recon import compare, ops_writer
from recon.bronze_counts import BronzeCount
from recon.correction import CorrectionResult
from recon.flink_meta import FlinkWindowRow

DT = datetime(2026, 9, 4, 1, 5, tzinfo=UTC)


def test_ops_keys_are_date_partitioned_jsonl() -> None:
    assert (
        ops_writer.recon_result_key("recon-x", DT)
        == "ops/reconciliation_result/date=2026-09-04/recon-x.jsonl"
    )
    assert (
        ops_writer.anomaly_key("recon-x", DT)
        == "ops/data_quality_anomaly/date=2026-09-04/recon-x.jsonl"
    )
    assert (
        ops_writer.settlement_history_key("recon-x", DT)
        == "ops/settlement_history/date=2026-09-04/recon-x.jsonl"
    )


def test_ops_keys_scope_concurrent_records_by_business_key() -> None:
    assert ops_writer.anomaly_key(
        "recon-x", DT, store_id="STORE-001", ingredient_id="ING-006"
    ) == (
        "ops/data_quality_anomaly/date=2026-09-04/"
        "recon-x-STORE-001-ING-006.jsonl"
    )
    assert ops_writer.settlement_history_key(
        "recon-x", DT, store_id="STORE-001", ingredient_id="ING-006"
    ) == (
        "ops/settlement_history/date=2026-09-04/"
        "recon-x-STORE-001-ING-006.jsonl"
    )
    assert ops_writer.recon_result_key(
        "recon-x-verify", DT, store_id="STORE-001", ingredient_id="ING-006"
    ) == (
        "ops/reconciliation_result/date=2026-09-04/"
        "recon-x-verify-STORE-001-ING-006.jsonl"
    )


def test_ops_keys_require_complete_business_key() -> None:
    try:
        ops_writer.anomaly_key("recon-x", DT, store_id="STORE-001")
    except ValueError as exc:
        assert str(exc) == "store_id and ingredient_id must be provided together"
    else:
        raise AssertionError("partial business key must be rejected")


def test_reconciliation_result_doc_flattens_keys() -> None:
    kr = compare.KeyResult(
        "STORE-001",
        "ING-101",
        BronzeCount("STORE-001", "ING-101", 10, 10, 110),
        FlinkWindowRow("STORE-001", "ING-101", 8, 8, 8, 0, 0, 0, 110, 110, 0),
        transport_ok=False,
        reasons=["transport_mismatch bronze=10 flink_raw=8"],
    )
    doc = ops_writer.reconciliation_result_doc(
        run_id="recon-x",
        phase="detect",
        window_start=DT,
        window_end=DT,
        checked_at=DT,
        outcome=compare.ReconOutcome(compare.FAIL, [kr]),
    )
    assert doc["status"] == "FAIL"
    key = doc["keys"][0]
    assert key["bronze_raw_record_count"] == 10
    assert key["flink_raw_source_count"] == 8
    assert key["transport_ok"] is False


def test_settlement_history_doc_records_prev_and_new() -> None:
    result = CorrectionResult(
        settled=True,
        current_settled_sequence=1250,
        new_settled_sequence=1300,
        new_settled_quantity="9200.00",
        new_settlement_version=18,
        source_event_ids=["e1", "e2"],
    )
    doc = ops_writer.settlement_history_doc(
        run_id="recon-x",
        emitted_at=DT.isoformat(),
        store_id="STORE-001",
        ingredient_id="ING-101",
        prev_settled_sequence=1250,
        prev_settlement_version=17,
        result=result,
    )
    assert doc["prev_settled_sequence"] == 1250
    assert doc["settled_sequence"] == 1300
    assert doc["settlement_version"] == 18
    assert doc["settled_quantity"] == "9200.00"


def test_write_jsonl_puts_ndjson() -> None:
    class FakeS3:
        def __init__(self) -> None:
            self.puts = []

        def put_object(self, **kwargs):
            self.puts.append(kwargs)

    s3 = FakeS3()
    ops_writer.write_jsonl(s3, "tablepulse-lake", "ops/x/date=2026-09-04/r.jsonl", [{"a": 1}, {"b": 2}])
    body = s3.puts[0]["Body"].decode("utf-8")
    assert [json.loads(line) for line in body.splitlines()] == [{"a": 1}, {"b": 2}]
