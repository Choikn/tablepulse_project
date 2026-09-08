"""API Gateway adapter for receiving one purchase order."""

from __future__ import annotations

import json
import os
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def _response(status: int, body: object) -> dict:
    return {
        "statusCode": status,
        "headers": {"content-type": "application/json; charset=utf-8"},
        "body": json.dumps(body, ensure_ascii=False, default=str),
    }


def handler(event, context):  # noqa: ANN001, ARG001
    route_params = event.get("pathParameters") or {}
    store_id = route_params.get("store_id")
    purchase_order_id = route_params.get("purchase_order_id")
    if not store_id or not purchase_order_id:
        return _response(
            400, {"detail": "store_id and purchase_order_id are required"}
        )

    base_url = (
        os.environ.get("BACKEND_API_BASE_URL")
        or os.environ.get("DECISION_API_BASE_URL", "")
    ).rstrip("/")
    if not base_url:
        return _response(500, {"detail": "backend API is not configured"})

    headers = {str(k).lower(): v for k, v in (event.get("headers") or {}).items()}
    forward_headers = {"accept": "application/json"}
    if headers.get("idempotency-key"):
        forward_headers["idempotency-key"] = headers["idempotency-key"]

    request = Request(
        f"{base_url}/stores/{store_id}/purchase-orders/{purchase_order_id}/receive",
        headers=forward_headers,
        method="POST",
    )
    try:
        with urlopen(request, timeout=12) as response:  # noqa: S310
            body = json.loads(response.read().decode("utf-8"))
            return _response(response.status, body)
    except HTTPError as exc:
        try:
            body = json.loads(exc.read().decode("utf-8"))
        except (TypeError, json.JSONDecodeError):
            body = {"detail": str(exc)}
        return _response(exc.code, body)
    except (TimeoutError, URLError, OSError) as exc:
        return _response(504, {"detail": f"backend API unavailable: {exc}"})
