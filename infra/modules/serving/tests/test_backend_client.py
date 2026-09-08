from __future__ import annotations

import json

from serving import backend_client


class _Response:
    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def read(self) -> bytes:
        return json.dumps(
            {"purchase_orders": [{"purchase_order_id": "PO-001"}]}
        ).encode()


def test_get_purchase_orders_reads_backend(monkeypatch) -> None:
    captured = {}

    def fake_urlopen(request, timeout):
        captured["url"] = request.full_url
        captured["timeout"] = timeout
        return _Response()

    monkeypatch.setattr(backend_client, "urlopen", fake_urlopen)

    result = backend_client.get_purchase_orders(
        "http://internal-backend", "STORE-001", ("ING-008", "ING-009"), timeout=5
    )

    assert result == [{"purchase_order_id": "PO-001"}]
    assert captured == {
        "url": (
            "http://internal-backend/stores/STORE-001/purchase-orders?"
            "ingredient_id=ING-008&ingredient_id=ING-009&latest=true"
        ),
        "timeout": 5,
    }


def test_get_purchase_orders_does_not_turn_invalid_response_into_empty(monkeypatch) -> None:
    class InvalidResponse(_Response):
        def read(self) -> bytes:
            return b"{}"

    monkeypatch.setattr(
        backend_client, "urlopen", lambda *_args, **_kwargs: InvalidResponse()
    )

    try:
        backend_client.get_purchase_orders(
            "http://internal-backend", "STORE-001", ("ING-008",), timeout=5
        )
    except backend_client.BackendApiError as exc:
        assert "invalid purchase-order" in str(exc)
    else:
        raise AssertionError("invalid PO response must fail closed")
