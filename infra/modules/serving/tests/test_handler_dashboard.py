from __future__ import annotations

import json
import sys
from types import SimpleNamespace

sys.modules.setdefault("boto3", SimpleNamespace())
import handler_dashboard  # noqa: E402
from serving.config import Config  # noqa: E402


class _Ddb:
    def query(self, **kwargs):  # noqa: ANN003
        return {"Items": []}


def _config() -> Config:
    return Config(
        store_id="STORE-001",
        realtime_table="table",
        lake_bucket="bucket",
        reference_key="reference.json",
        bedrock_region="ca-central-1",
        bedrock_model="model",
        guardrail_id="",
        guardrail_version="DRAFT",
        analytics_enabled=False,
        athena_workgroup="",
        athena_output="",
        glue_database="",
        decision_api_base_url="http://internal-backend",
        decision_api_timeout_seconds=5,
    )


def test_dashboard_includes_purchase_orders(monkeypatch) -> None:
    monkeypatch.setattr(handler_dashboard, "_CFG", _config())
    monkeypatch.setattr(handler_dashboard, "_DDB", _Ddb())
    monkeypatch.setattr(handler_dashboard, "_reference", lambda _cfg: {"store": {}})
    monkeypatch.setattr(
        handler_dashboard,
        "get_purchase_orders",
        lambda *_args, **_kwargs: [
            {"purchase_order_id": "PO-001", "ingredient_id": "ING-008", "status": "ORDERED"}
        ],
    )
    monkeypatch.setattr(
        handler_dashboard,
        "build_decision_payload",
        lambda *_args: {
            "items": [
                {"ingredient_id": "ING-008", "recommended_quantity": 100}
            ]
        },
    )

    result = handler_dashboard.handler({}, None)

    assert result["statusCode"] == 200
    assert json.loads(result["body"])["purchase_orders"] == [
        {"purchase_order_id": "PO-001", "ingredient_id": "ING-008", "status": "ORDERED"}
    ]


def test_dashboard_fails_closed_when_purchase_orders_unavailable(monkeypatch) -> None:
    monkeypatch.setattr(handler_dashboard, "_CFG", _config())
    monkeypatch.setattr(handler_dashboard, "_DDB", _Ddb())
    monkeypatch.setattr(handler_dashboard, "_reference", lambda _cfg: {"store": {}})
    monkeypatch.setattr(
        handler_dashboard,
        "build_decision_payload",
        lambda *_args: {
            "items": [
                {"ingredient_id": "ING-008", "recommended_quantity": 100}
            ]
        },
    )
    monkeypatch.setattr(
        handler_dashboard,
        "get_purchase_orders",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            handler_dashboard.BackendApiError("unavailable")
        ),
    )

    result = handler_dashboard.handler({}, None)

    assert result["statusCode"] == 503
    assert json.loads(result["body"])["code"] == "PO_STATE_UNAVAILABLE"
