"""HTTP client boundary for the operational Restaurant Backend."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from app.domains.restaurant.master_data import restaurant_master_data_from_document
from app.domains.restaurant.models import RestaurantMasterData


@dataclass(frozen=True, slots=True)
class AvailableMenu:
    menu_id: str
    unit_price: int


class BackendClient(Protocol):
    """Operations required by the realtime customer producer."""

    def available_menus(self, store_id: str) -> tuple[AvailableMenu, ...]: ...

    def create_order(
        self, store_id: str, items: tuple[tuple[str, int], ...], idempotency_key: str
    ) -> None: ...


class BackendRequestError(RuntimeError):
    """Raised when the operational Backend cannot fulfill a client request."""


class HttpBackendClient:
    """Small synchronous client for Backend menu and order APIs."""

    def __init__(self, base_url: str, timeout: float) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout

    def available_menus(self, store_id: str) -> tuple[AvailableMenu, ...]:
        document = self._request("GET", f"/stores/{store_id}/menu-availability")
        menus = document.get("menus")
        if not isinstance(menus, list):
            msg = "Backend menu-availability response must contain a menus list"
            raise BackendRequestError(msg)
        available: list[AvailableMenu] = []
        for item in menus:
            if not isinstance(item, dict) or item.get("available") is not True:
                continue
            menu_id = item.get("menu_id")
            unit_price = item.get("unit_price")
            if (
                not isinstance(menu_id, str)
                or not menu_id
                or not isinstance(unit_price, int)
                or isinstance(unit_price, bool)
            ):
                msg = "Backend menu-availability response contains an invalid menu"
                raise BackendRequestError(msg)
            available.append(AvailableMenu(menu_id, unit_price))
        return tuple(available)

    def restaurant_master_data(self) -> RestaurantMasterData:
        """Read the seed-compatible Stable Master Data reference from Backend."""
        return restaurant_master_data_from_document(
            self._request("GET", "/realtime/master-data")
        )

    def create_order(
        self, store_id: str, items: tuple[tuple[str, int], ...], idempotency_key: str
    ) -> None:
        self._request(
            "POST",
            f"/stores/{store_id}/orders",
            {
                "items": [
                    {"menu_id": menu_id, "quantity": quantity}
                    for menu_id, quantity in items
                ]
            },
            {"Idempotency-Key": idempotency_key},
        )

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, object] | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        request_headers = {"Accept": "application/json", **(headers or {})}
        payload = None
        if body is not None:
            payload = json.dumps(body).encode()
            request_headers["Content-Type"] = "application/json"
        request = Request(
            f"{self._base_url}{path}",
            data=payload,
            headers=request_headers,
            method=method,
        )
        try:
            with urlopen(request, timeout=self._timeout) as response:  # noqa: S310
                document = json.load(response)
        except (HTTPError, URLError, TimeoutError) as error:
            msg = f"Backend request failed: {method} {path}"
            raise BackendRequestError(msg) from error
        except json.JSONDecodeError as error:
            msg = f"Backend returned invalid JSON: {method} {path}"
            raise BackendRequestError(msg) from error
        if not isinstance(document, dict):
            msg = f"Backend returned a non-object response: {method} {path}"
            raise BackendRequestError(msg)
        return document
