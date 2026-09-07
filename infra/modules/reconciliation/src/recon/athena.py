"""Athena StartQueryExecution + 폴링 + 결과 파싱 (얇은 boto3 래퍼)."""

from __future__ import annotations

import time
from collections.abc import Iterator

_TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED"}


class AthenaQueryError(RuntimeError):
    pass


def run_query(
    client,
    *,
    query: str,
    workgroup: str,
    output_location: str,
    poll_seconds: float = 1.0,
    timeout_seconds: float = 120.0,
) -> list[dict[str, str]]:
    """쿼리를 실행하고 행을 ``{column: value}`` dict 리스트로 반환한다."""
    started = client.start_query_execution(
        QueryString=query,
        WorkGroup=workgroup,
        ResultConfiguration={"OutputLocation": output_location},
    )
    qid = started["QueryExecutionId"]

    deadline = time.monotonic() + timeout_seconds
    while True:
        info = client.get_query_execution(QueryExecutionId=qid)
        status = info["QueryExecution"]["Status"]["State"]
        if status in _TERMINAL:
            break
        if time.monotonic() > deadline:
            client.stop_query_execution(QueryExecutionId=qid)
            raise AthenaQueryError(f"query {qid} timed out after {timeout_seconds}s")
        time.sleep(poll_seconds)

    if status != "SUCCEEDED":
        reason = (
            info["QueryExecution"]["Status"]
            .get("StateChangeReason", "")
            .strip()
        )
        raise AthenaQueryError(f"query {qid} {status}: {reason}")

    return list(_rows(client, qid))


def _rows(client, qid: str) -> Iterator[dict[str, str]]:
    header: list[str] | None = None
    token: str | None = None
    while True:
        kwargs = {"QueryExecutionId": qid, "MaxResults": 1000}
        if token:
            kwargs["NextToken"] = token
        page = client.get_query_results(**kwargs)
        rows = page["ResultSet"]["Rows"]
        for idx, row in enumerate(rows):
            values = [cell.get("VarCharValue") for cell in row["Data"]]
            if header is None and token is None and idx == 0:
                header = [v or "" for v in values]
                continue
            yield dict(zip(header or [], values, strict=False))
        token = page.get("NextToken")
        if not token:
            return
