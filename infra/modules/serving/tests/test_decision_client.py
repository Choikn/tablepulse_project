from __future__ import annotations

import json
from unittest.mock import patch

from serving.decision_client import DecisionClientError, read_inventory_risk


class _Response:
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def read(self):
        return json.dumps({"store_id": "STORE-001", "items": []}).encode()


def test_client_validates_backend_response() -> None:
    with patch("serving.decision_client.urlopen", return_value=_Response()):
        assert read_inventory_risk("http://backend", "STORE-001", 1)["items"] == []


def test_client_fails_closed_on_unavailable_backend() -> None:
    with patch("serving.decision_client.urlopen", side_effect=OSError("timeout")):
        try:
            read_inventory_risk("http://backend", "STORE-001", 1)
        except DecisionClientError as error:
            assert str(error) == "decision API unavailable: timeout"
        else:
            raise AssertionError("expected DecisionClientError")
