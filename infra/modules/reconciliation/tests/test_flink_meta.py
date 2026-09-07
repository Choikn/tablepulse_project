from __future__ import annotations

from recon import flink_meta


def _item(**over) -> dict:
    base = {
        "PK": {"S": "RECON#STORE#STORE-001#INGREDIENT#ING-101"},
        "SK": {"S": "WINDOW#2026-09-04T04:00"},
        "store_id": {"S": "STORE-001"},
        "ingredient_id": {"S": "ING-101"},
        "raw_source_count": {"N": "12"},
        "accounted_count": {"N": "12"},
        "accepted_count": {"N": "10"},
        "duplicate_count": {"N": "1"},
        "parse_reject_count": {"N": "0"},
        "contract_reject_count": {"N": "1"},
        "max_seen_sequence": {"N": "112"},
        "last_contiguous_sequence": {"N": "112"},
        "unresolved_gap_count": {"N": "0"},
    }
    base.update(over)
    return base


def test_parse_row_reads_numbers() -> None:
    row = flink_meta.parse_row(_item())
    assert row is not None
    assert row.store_id == "STORE-001"
    assert row.raw_source_count == 12
    assert row.accounted_count == 12
    assert row.last_contiguous_sequence == 112


def test_parse_row_derives_key_from_pk_when_attrs_absent() -> None:
    item = _item()
    del item["store_id"]
    del item["ingredient_id"]
    row = flink_meta.parse_row(item)
    assert row is not None
    assert (row.store_id, row.ingredient_id) == ("STORE-001", "ING-101")


def test_parse_row_legacy_input_record_count_fallback() -> None:
    item = _item()
    del item["raw_source_count"]
    del item["accounted_count"]
    item["input_record_count"] = {"N": "9"}
    row = flink_meta.parse_row(item)
    assert row is not None
    assert row.raw_source_count == 9
    # accounted fallback = accepted+dup+parse+contract = 10+1+0+1
    assert row.accounted_count == 12


def test_fetch_window_rows_scans_and_indexes_by_key() -> None:
    class FakeDdb:
        def __init__(self) -> None:
            self.calls = []

        def scan(self, **kwargs):
            self.calls.append(kwargs)
            return {"Items": [_item()]}

    ddb = FakeDdb()
    out = flink_meta.fetch_window_rows(ddb, "tablepulse-realtime", "WINDOW#2026-09-04T04:00")
    assert list(out) == [("STORE-001", "ING-101")]
    assert ddb.calls[0]["ExpressionAttributeValues"][":sk"]["S"] == "WINDOW#2026-09-04T04:00"
