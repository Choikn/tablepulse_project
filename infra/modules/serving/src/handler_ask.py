"""POST /api/ask — 자연어 질문 → 답변.

Router Lambda 패턴 (고정 2회 LLM 호출):
  1) 의도추출 LLM  → point / analytics + 파라미터
  2) point    → DynamoDB Query (지금 상태)
     analytics → Athena 템플릿 쿼리 (과거/집계)  [ANALYTICS_ENABLED일 때만]
  3) 응답포맷 LLM  → 한국어 답변
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import boto3

from serving import dynamo, router
from serving.clients import athena_query, bedrock_text, load_reference
from serving.config import Config

_CFG: Config | None = None
_DDB = None
_S3 = None
_BEDROCK = None
_ATHENA = None
_REFERENCE: dict | None = None


def _cfg() -> Config:
    global _CFG
    if _CFG is None:
        _CFG = Config.from_env()
    return _CFG


def _clients(cfg: Config):
    global _DDB, _S3, _BEDROCK, _ATHENA
    if _DDB is None:
        _DDB = boto3.client("dynamodb")
    if _S3 is None:
        _S3 = boto3.client("s3")
    if _BEDROCK is None:
        _BEDROCK = boto3.client("bedrock-runtime", region_name=cfg.bedrock_region)
    if _ATHENA is None and cfg.analytics_enabled:
        _ATHENA = boto3.client("athena")


def _reference(cfg: Config) -> dict:
    global _REFERENCE
    if _REFERENCE is None:
        _REFERENCE = load_reference(_S3, cfg.lake_bucket, cfg.reference_key)
    return _REFERENCE


def _response(status: int, body: dict) -> dict:
    return {
        "statusCode": status,
        "headers": {"content-type": "application/json; charset=utf-8"},
        "body": json.dumps(body, ensure_ascii=False),
    }


def _query_store(cfg: Config) -> dict:
    resp = _DDB.query(
        TableName=cfg.realtime_table,
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={":pk": {"S": f"STORE#{cfg.store_id}"}},
    )
    return dynamo.parse_store_items(resp.get("Items", []))


def _point_lookup(cfg: Config, intent: dict) -> dict:
    parsed = _query_store(cfg)
    ref = _reference(cfg)
    metric = intent["metric"]
    if metric == "today_sales":
        return {"kind": "today_sales", "data": parsed["sales"]}
    if metric == "menu_sales":
        menu_ref = ref.get("menus", {})
        return {
            "kind": "menu_sales",
            "data": [
                {
                    "menu_name": menu_ref.get(m["menu_id"], {}).get(
                        "name", m["menu_id"]
                    ),
                    **m,
                }
                for m in parsed["menus"]
            ],
        }

    # inventory (기본) — ingredient_hint 로 필터
    ing_ref = ref.get("ingredients", {})
    hint = intent.get("ingredient_hint", "").lower()

    def label(inv):
        return ing_ref.get(inv["ingredient_id"], {}).get(
            "name", inv["ingredient_id"]
        )

    rows = [
        {
            "ingredient_name": label(inv),
            "ingredient_id": inv["ingredient_id"],
            "unit": inv["unit"],
            "settled": inv["settlement_version"] > 0,
            "current_quantity": (
                float(inv["current_quantity_projection"])
                if inv["settlement_version"] > 0
                and inv["current_quantity_projection"] is not None
                else None
            ),
            "recent_consumption_quantity_1h": (
                float(inv["recent_consumption_quantity_1h"])
                if inv["recent_consumption_quantity_1h"] is not None
                else None
            ),
            "note": (
                None
                if inv["settlement_version"] > 0
                else "정산 전 — 절대 재고 미확정(최근 소비량만 유효)"
            ),
        }
        for inv in parsed["inventory"]
    ]
    if hint:
        filtered = [r for r in rows if hint in r["ingredient_name"].lower()]
        rows = filtered or rows
    return {"kind": "inventory", "data": rows}


def _analytics(cfg: Config, intent: dict) -> dict:
    if not cfg.analytics_enabled:
        return {"kind": "analytics_unavailable", "data": None}
    now = datetime.now(UTC)
    sql = router.render_template(
        intent["template"],
        db=cfg.glue_database,
        store_id=cfg.store_id,
        y=f"{now:%Y}",
        m=f"{now:%m}",
        d=f"{now:%d}",
    )
    try:
        rows = athena_query(
            _ATHENA,
            query=sql,
            workgroup=cfg.athena_workgroup,
            output_location=cfg.athena_output,
        )
    except Exception as exc:  # noqa: BLE001
        return {"kind": "analytics_error", "data": str(exc)}
    return {"kind": intent["template"], "data": rows[:50]}


def handler(event, context):  # noqa: ANN001, ARG001
    cfg = _cfg()
    _clients(cfg)

    try:
        payload = json.loads(event.get("body") or "{}")
    except (ValueError, TypeError):
        payload = {}
    question = str(payload.get("question") or "").strip()[:500]
    if not question:
        return _response(400, {"error": "question is required"})

    gr = {
        "guardrail_id": cfg.guardrail_id,
        "guardrail_version": cfg.guardrail_version,
    }

    # 1) 의도추출 LLM
    try:
        raw_intent = bedrock_text(
            _BEDROCK,
            model_id=cfg.bedrock_model,
            system=router.INTENT_SYSTEM_PROMPT,
            user=question,
            max_tokens=150,
            **gr,
        )
    except Exception as exc:  # noqa: BLE001
        return _response(
            502,
            {
                "error": "bedrock_unavailable",
                "detail": str(exc)[:300],
                "hint": (
                    f"{cfg.bedrock_region} 에서 {cfg.bedrock_model} "
                    "모델 액세스 활성화 필요"
                ),
            },
        )
    intent = router.parse_intent(raw_intent)

    # 2) 조회
    if intent["type"] == "analytics":
        result = _analytics(cfg, intent)
    else:
        result = _point_lookup(cfg, intent)

    # 3) 응답포맷 LLM
    answer = bedrock_text(
        _BEDROCK,
        model_id=cfg.bedrock_model,
        system=router.answer_system_prompt(),
        user=f"질문: {question}\n\n조회결과:\n{json.dumps(result, ensure_ascii=False)}",
        max_tokens=220,
        **gr,
    )

    return _response(
        200,
        {
            "question": question,
            "answer": answer,
            "intent": intent,
            "source": result["kind"],
        },
    )
