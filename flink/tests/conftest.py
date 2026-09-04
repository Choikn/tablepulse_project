"""실시간 job 테스트용 공용 pytest 헬퍼."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

FIXTURES_DIR = Path(__file__).parent / "fixtures"


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES_DIR


def read_jsonl(name: str) -> list[dict]:
    """fixture ``.jsonl`` 파일을 디코드된 객체 리스트로 읽는다."""
    path = FIXTURES_DIR / name
    lines = path.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines if line.strip()]


def wire_bytes(name: str) -> bytes:
    """fixture 파일의 첫 레코드를 compact JSON bytes로 반환한다."""
    [record] = read_jsonl(name)
    return json.dumps(record, separators=(",", ":")).encode()
