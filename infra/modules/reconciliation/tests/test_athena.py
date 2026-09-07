from __future__ import annotations

import pytest

from recon import athena


class FakeAthena:
    def __init__(self, *, states, pages, fail_reason=""):
        self._states = list(states)
        self._pages = list(pages)
        self._fail_reason = fail_reason
        self.stopped = False

    def start_query_execution(self, **kwargs):
        self.started = kwargs
        return {"QueryExecutionId": "q-1"}

    def get_query_execution(self, **kwargs):
        state = self._states.pop(0) if len(self._states) > 1 else self._states[0]
        status = {"State": state}
        if state == "FAILED":
            status["StateChangeReason"] = self._fail_reason
        return {"QueryExecution": {"Status": status}}

    def stop_query_execution(self, **kwargs):
        self.stopped = True

    def get_query_results(self, **kwargs):
        return self._pages.pop(0)


def _row(*vals):
    return {"Data": [{"VarCharValue": v} for v in vals]}


def test_run_query_skips_header_and_returns_dicts() -> None:
    client = FakeAthena(
        states=["RUNNING", "SUCCEEDED"],
        pages=[
            {
                "ResultSet": {
                    "Rows": [
                        _row("store_id", "raw_record_count"),
                        _row("STORE-001", "10"),
                        _row("STORE-002", "3"),
                    ]
                }
            }
        ],
    )
    rows = athena.run_query(
        client, query="SELECT 1", workgroup="wg", output_location="s3://x/", poll_seconds=0
    )
    assert rows == [
        {"store_id": "STORE-001", "raw_record_count": "10"},
        {"store_id": "STORE-002", "raw_record_count": "3"},
    ]


def test_run_query_paginates() -> None:
    client = FakeAthena(
        states=["SUCCEEDED"],
        pages=[
            {
                "ResultSet": {"Rows": [_row("a"), _row("1")]},
                "NextToken": "t2",
            },
            {"ResultSet": {"Rows": [_row("2")]}},
        ],
    )
    rows = athena.run_query(
        client, query="q", workgroup="wg", output_location="s3://x/", poll_seconds=0
    )
    assert [r["a"] for r in rows] == ["1", "2"]


def test_run_query_raises_on_failure() -> None:
    client = FakeAthena(states=["FAILED"], pages=[], fail_reason="SYNTAX_ERROR")
    with pytest.raises(athena.AthenaQueryError, match="SYNTAX_ERROR"):
        athena.run_query(
            client, query="q", workgroup="wg", output_location="s3://x/", poll_seconds=0
        )
