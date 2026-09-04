import json

from app.domains.restaurant.master_data import (
    DEFAULT_SEED_DIR,
    MASTER_DATA_COLLECTION_NAMES,
)
from app.realtime.backend_client import HttpBackendClient


class Response:
    def __init__(self, document: dict[str, object]) -> None:
        self._payload = json.dumps(document).encode()

    def __enter__(self):
        return self

    def __exit__(self, *args) -> None:
        pass

    def read(self, amount: int | None = None) -> bytes:
        if amount is None:
            amount = len(self._payload)
        payload, self._payload = self._payload[:amount], self._payload[amount:]
        return payload


def test_http_backend_client_reads_only_available_menus(monkeypatch) -> None:
    def respond(request, timeout):
        assert request.full_url.endswith("/stores/STORE-001/menu-availability")
        assert timeout == 2
        return Response(
            {
                "store_id": "STORE-001",
                "menus": [
                    {"menu_id": "MENU-001", "unit_price": 9000, "available": True},
                    {"menu_id": "MENU-002", "unit_price": 8000, "available": False},
                ],
            }
        )

    monkeypatch.setattr("app.realtime.backend_client.urlopen", respond)

    menus = HttpBackendClient("http://backend:8000", 2).available_menus("STORE-001")

    assert [(menu.menu_id, menu.unit_price) for menu in menus] == [("MENU-001", 9000)]


def test_http_backend_client_posts_order_with_idempotency_key(monkeypatch) -> None:
    requests = []

    def respond(request, timeout):
        requests.append(request)
        return Response({"order_id": "ORDER-001"})

    monkeypatch.setattr("app.realtime.backend_client.urlopen", respond)

    HttpBackendClient("http://backend:8000/", 2).create_order(
        "STORE-001", (("MENU-004", 2),), "run-001:request-001"
    )

    request = requests[0]
    assert request.full_url.endswith("/stores/STORE-001/orders")
    assert request.method == "POST"
    assert json.loads(request.data) == {
        "items": [{"menu_id": "MENU-004", "quantity": 2}]
    }
    assert request.headers["Idempotency-key"] == "run-001:request-001"


def test_http_backend_client_parses_seed_compatible_realtime_master_data(
    monkeypatch,
) -> None:
    document = {
        name: json.loads((DEFAULT_SEED_DIR / f"{name}.json").read_text())[name]
        for name in MASTER_DATA_COLLECTION_NAMES
    }

    def respond(request, timeout):
        assert request.full_url.endswith("/realtime/master-data")
        assert timeout == 2
        return Response(document)

    monkeypatch.setattr("app.realtime.backend_client.urlopen", respond)

    master_data = HttpBackendClient("http://backend:8000", 2).restaurant_master_data()

    assert {store.store_id for store in master_data.stores} == {
        "STORE-001",
        "STORE-002",
    }
    assert master_data.suppliers[0].lead_time_days == 2
