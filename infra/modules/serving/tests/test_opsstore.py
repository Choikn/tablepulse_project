from __future__ import annotations

import json

from serving.opsstore import load_ops


class _Body:
    def __init__(self, value: bytes) -> None:
        self._value = value

    def read(self) -> bytes:
        return self._value


class _S3:
    def __init__(self) -> None:
        self.prefixes: list[str] = []

    def get_paginator(self, _name: str):
        return self

    def paginate(self, *, Bucket: str, Prefix: str):  # noqa: N803
        self.prefixes.append(Prefix)
        if Prefix == "ops/processing_run/run_date=2026-09-08/":
            yield {
                "Contents": [
                    {
                        "Key": "ops/processing_run/run_date=2026-09-08/run.jsonl"
                    }
                ]
            }
        else:
            yield {"Contents": []}

    def get_object(self, *, Bucket: str, Key: str):  # noqa: N803
        return {
            "Body": _Body(
                (json.dumps({"phase": "gold", "status": "SUCCEEDED"}) + "\n").encode()
            )
        }


def test_load_ops_uses_run_date_for_processing_runs(monkeypatch) -> None:
    monkeypatch.setattr(
        "serving.opsstore._dates", lambda _days: ["2026-09-08"]
    )
    s3 = _S3()

    result = load_ops(s3, "tablepulse-lake", lookback_days=1)

    assert result["processing_run"] == [{"phase": "gold", "status": "SUCCEEDED"}]
    assert "ops/processing_run/run_date=2026-09-08/" in s3.prefixes
    assert "ops/processing_run/date=2026-09-08/" not in s3.prefixes
