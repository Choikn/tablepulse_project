from __future__ import annotations

import json

import handler_purchase_order


class _Response:
    status = 201

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def read(self) -> bytes:
        return json.dumps(
            {
                "demo_run_id": "api-request-1",
                "purchase_orders": [{"purchase_order_id": "PO-1"}],
            }
        ).encode()


def test_handler_proxies_to_existing_internal_demo_workflow(monkeypatch) -> None:
    captured = {}

    def fake_urlopen(request, timeout):
        captured["url"] = request.full_url
        captured["timeout"] = timeout
        captured["body"] = json.loads(request.data)
        return _Response()

    monkeypatch.setenv("BACKEND_API_BASE_URL", "http://internal-backend")
    monkeypatch.setattr(handler_purchase_order, "urlopen", fake_urlopen)

    result = handler_purchase_order.handler(
        {
            "pathParameters": {"store_id": "STORE-001"},
            "headers": {"Idempotency-Key": "request-1"},
            "body": json.dumps(
                {"items": [{"ingredient_id": "ING-001", "quantity": 10}]}
            ),
        },
        None,
    )

    assert result["statusCode"] == 201
    assert captured == {
        "url": (
            "http://internal-backend/internal/demo/stores/STORE-001/"
            "purchase-orders"
        ),
        "timeout": 12,
        "body": {
            "demo_run_id": "api-request-1",
            "items": [{"ingredient_id": "ING-001", "quantity": 10}],
        },
    }
    body = json.loads(result["body"])
    assert body["purchase_order_id"] == "PO-1"
    assert body["purchase_orders"] == [{"purchase_order_id": "PO-1"}]


def test_frontend_response_does_not_choose_an_ambiguous_purchase_order() -> None:
    body = {
        "purchase_orders": [
            {"purchase_order_id": "PO-1"},
            {"purchase_order_id": "PO-2"},
        ]
    }

    assert handler_purchase_order._frontend_response(body) == body


def test_handler_requires_idempotency_key(monkeypatch) -> None:
    monkeypatch.setenv("BACKEND_API_BASE_URL", "http://internal-backend")
    result = handler_purchase_order.handler(
        {
            "pathParameters": {"store_id": "STORE-001"},
            "headers": {},
            "body": "{}",
        },
        None,
    )
    assert result["statusCode"] == 400
    assert json.loads(result["body"])["detail"] == "Idempotency-Key is required"
