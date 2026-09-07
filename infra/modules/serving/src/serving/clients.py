"""얇은 boto3 래퍼 (S3 reference 로드, Bedrock 호출, Athena 실행)."""

from __future__ import annotations

import json
import time


def load_reference(s3, bucket: str, key: str) -> dict:
    """마스터데이터 JSON 로드. 없으면 빈 dict (이름은 ID로 폴백)."""
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        return json.loads(obj["Body"].read())
    except Exception:  # noqa: BLE001  (NoSuchKey / AccessDenied / JSON 오류 전부 폴백)
        return {}


def bedrock_text(
    bedrock,
    *,
    model_id: str,
    system: str,
    user: str,
    max_tokens: int = 400,
    guardrail_id: str = "",
    guardrail_version: str = "DRAFT",
) -> str:
    """Anthropic Messages 포맷으로 InvokeModel 1회 → 텍스트.

    ``model_id`` 는 bare 모델 id 든 cross-region inference profile id 든 그대로 전달.
    ``guardrail_id`` 지정 시 Bedrock Guardrail을 적용한다.
    """
    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": max_tokens,
        "temperature": 0,
        "system": system,
        "messages": [{"role": "user", "content": user}],
    }
    kwargs: dict = {"modelId": model_id, "body": json.dumps(body)}
    if guardrail_id:
        kwargs["guardrailIdentifier"] = guardrail_id
        kwargs["guardrailVersion"] = guardrail_version
    resp = bedrock.invoke_model(**kwargs)
    payload = json.loads(resp["body"].read())
    if payload.get("amazon-bedrock-guardrailAction") == "INTERVENED":
        return "요청을 처리할 수 없습니다. 매장 재고/매출 관련 질문만 답변합니다."
    parts = payload.get("content", [])
    return "".join(
        p.get("text", "") for p in parts if p.get("type") == "text"
    ).strip()


class AthenaError(RuntimeError):
    pass


def athena_query(
    athena,
    *,
    query: str,
    workgroup: str,
    output_location: str,
    poll_seconds: float = 1.0,
    timeout_seconds: float = 30.0,
) -> list[dict[str, str]]:
    started = athena.start_query_execution(
        QueryString=query,
        WorkGroup=workgroup,
        ResultConfiguration={"OutputLocation": output_location},
    )
    qid = started["QueryExecutionId"]
    deadline = time.monotonic() + timeout_seconds
    while True:
        info = athena.get_query_execution(QueryExecutionId=qid)
        state = info["QueryExecution"]["Status"]["State"]
        if state == "SUCCEEDED":
            break
        if state in ("FAILED", "CANCELLED"):
            reason = info["QueryExecution"]["Status"].get("StateChangeReason", state)
            raise AthenaError(reason)
        if time.monotonic() > deadline:
            raise AthenaError("athena query timeout")
        time.sleep(poll_seconds)

    rows: list[dict[str, str]] = []
    paginator = athena.get_paginator("get_query_results")
    header: list[str] = []
    for page in paginator.paginate(QueryExecutionId=qid):
        for i, row in enumerate(page["ResultSet"]["Rows"]):
            values = [c.get("VarCharValue", "") for c in row["Data"]]
            if not header:
                header = values
                continue
            if i == 0:
                continue
            rows.append(dict(zip(header, values, strict=False)))
    return rows
