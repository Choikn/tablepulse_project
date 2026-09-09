"""API Gateway adapter for the existing internal purchase-order workflow.

The handler intentionally contains no purchase-order business logic.  It only
proxies the browser request to the private Backend ALB, where the existing
PostgreSQL transaction and outbox path remains the source of truth.
"""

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


def _frontend_response(body: object) -> object:
    """Preserve the backend payload and expose the single-approval PO id."""
    if not isinstance(body, dict):
        return body
    purchase_orders = body.get("purchase_orders")
    if not isinstance(purchase_orders, list) or len(purchase_orders) != 1:
        return body
    purchase_order = purchase_orders[0]
    if not isinstance(purchase_order, dict) or not purchase_order.get(
        "purchase_order_id"
    ):
        return body
    return {**body, "purchase_order_id": purchase_order["purchase_order_id"]}


def handler(event, context):  # noqa: ANN001, ARG001
    route_params = event.get("pathParameters") or {}
    store_id = route_params.get("store_id")
    if not store_id:
        return _response(400, {"detail": "store_id is required"})

    headers = {str(k).lower(): v for k, v in (event.get("headers") or {}).items()}
    idempotency_key = headers.get("idempotency-key")
    if not idempotency_key:
        return _response(400, {"detail": "Idempotency-Key is required"})

    raw_body = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        import base64

        raw_body = base64.b64decode(raw_body).decode("utf-8")
    try:
        payload = json.loads(raw_body)
    except (TypeError, json.JSONDecodeError):
        return _response(400, {"detail": "request body must be JSON"})

    base_url = (
        os.environ.get("BACKEND_API_BASE_URL")
        or os.environ.get("DECISION_API_BASE_URL", "")
    ).rstrip("/")
    if not base_url:
        return _response(500, {"detail": "backend API is not configured"})

    # Reuse the existing dev/demo application workflow.  The Lambda is the
    # public API adapter; the Backend endpoint remains internal and owns the
    # PostgreSQL transaction plus outbox publication.
    demo_payload = {
        "demo_run_id": f"api-{idempotency_key}",
        "items": payload.get("items", []),
    }
    request = Request(
        f"{base_url}/internal/demo/stores/{store_id}/purchase-orders",
        data=json.dumps(demo_payload).encode("utf-8"),
        headers={
            "content-type": "application/json",
            "idempotency-key": idempotency_key,
        },
        method="POST",
    )
    try:
        with urlopen(request, timeout=12) as response:  # noqa: S310 - private ALB URL from Terraform
            body = json.loads(response.read().decode("utf-8"))
            return _response(response.status, _frontend_response(body))
    except HTTPError as exc:
        try:
            body = json.loads(exc.read().decode("utf-8"))
        except (TypeError, json.JSONDecodeError):
            body = {"detail": str(exc)}
        return _response(exc.code, body)
    except (TimeoutError, URLError) as exc:
        return _response(504, {"detail": f"backend API unavailable: {exc}"})
