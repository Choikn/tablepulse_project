from __future__ import annotations

import json

import handler_purchase_order_receive


class _Response:
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def read(self) -> bytes:
        return json.dumps(
            {
                "purchase_order_id": "PO-001",
                "status": "RECEIVED",
                "received_quantity": "119200.0008",
            }
        ).encode()


def test_handler_proxies_receive_request(monkeypatch) -> None:
    captured = {}

    def fake_urlopen(request, timeout):
        captured["url"] = request.full_url
        captured["timeout"] = timeout
        captured["headers"] = dict(request.header_items())
        return _Response()

    monkeypatch.setenv("BACKEND_API_BASE_URL", "http://internal-backend")
    monkeypatch.setattr(handler_purchase_order_receive, "urlopen", fake_urlopen)

    result = handler_purchase_order_receive.handler(
        {
            "pathParameters": {
                "store_id": "STORE-001",
                "purchase_order_id": "PO-001",
            },
            "headers": {"Idempotency-Key": "receive-1"},
        },
        None,
    )

    assert result["statusCode"] == 200
    assert captured["url"] == (
        "http://internal-backend/stores/STORE-001/"
        "purchase-orders/PO-001/receive"
    )
    assert captured["timeout"] == 12
    assert captured["headers"]["Idempotency-key"] == "receive-1"


def test_handler_requires_path_parameters(monkeypatch) -> None:
    monkeypatch.setenv("BACKEND_API_BASE_URL", "http://internal-backend")
    result = handler_purchase_order_receive.handler(
        {"pathParameters": {"store_id": "STORE-001"}}, None
    )

    assert result["statusCode"] == 400
