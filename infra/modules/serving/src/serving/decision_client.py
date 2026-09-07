"""Thin HTTP client for the backend TRE-41 Decision API."""

from __future__ import annotations

import json
from urllib.error import URLError
from urllib.request import Request, urlopen


class DecisionClientError(RuntimeError):
    pass


def read_inventory_risk(base_url: str, store_id: str, timeout: float) -> dict:
    if not base_url:
        raise DecisionClientError("decision API is not configured")
    request = Request(
        f"{base_url}/stores/{store_id}/decisions/inventory-risk",
        headers={"accept": "application/json"},
        method="GET",
    )
    try:
        with urlopen(request, timeout=timeout) as response:  # noqa: S310
            if response.status != 200:
                raise DecisionClientError(f"decision API returned {response.status}")
            payload = json.loads(response.read())
    except (OSError, URLError, ValueError) as error:
        raise DecisionClientError(f"decision API unavailable: {error}") from error
    if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
        raise DecisionClientError("invalid decision API response")
    return payload
