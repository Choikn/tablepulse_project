"""Small HTTP client for the private operational Backend API."""

from __future__ import annotations

import json
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


class BackendApiError(RuntimeError):
    """Backend could not provide a valid response to the serving Lambda."""

    def __init__(self, message: str, *, status_code: int = 503) -> None:
        super().__init__(message)
        self.status_code = status_code


def _json_response(response) -> object:  # noqa: ANN001
    try:
        return json.loads(response.read().decode("utf-8"))
    except (TypeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BackendApiError("backend API returned invalid JSON") from exc


def get_purchase_orders(
    base_url: str,
    store_id: str,
    ingredient_ids: tuple[str, ...],
    *,
    timeout: float,
) -> list[dict]:
    """Read current PO state from Backend; never treats failure as empty data."""
    if not base_url:
        raise BackendApiError("backend API is not configured", status_code=500)
    query = [("ingredient_id", ingredient_id) for ingredient_id in ingredient_ids]
    query.append(("latest", "true"))
    request = Request(
        f"{base_url.rstrip('/')}/stores/{store_id}/purchase-orders?{urlencode(query)}",
        headers={"accept": "application/json"},
        method="GET",
    )
    try:
        with urlopen(request, timeout=timeout) as response:  # noqa: S310
            body = _json_response(response)
    except HTTPError as exc:
        raise BackendApiError(
            f"backend API returned HTTP {exc.code}", status_code=503
        ) from exc
    except (TimeoutError, URLError, OSError) as exc:
        raise BackendApiError(f"backend API unavailable: {exc}") from exc

    if not isinstance(body, dict) or not isinstance(body.get("purchase_orders"), list):
        raise BackendApiError("backend API returned an invalid purchase-order document")
    return [item for item in body["purchase_orders"] if isinstance(item, dict)]
