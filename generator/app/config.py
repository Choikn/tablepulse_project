"""Configuration for the realtime customer traffic producer."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from app.domains.restaurant.scenarios import ScenarioName


class SimulationMode(StrEnum):
    HISTORICAL = "historical"
    REALTIME = "realtime"


@dataclass(frozen=True, slots=True)
class Settings:
    """Validated Realtime Producer settings.

    Historical mode remains parseable for compatibility, but its CLI settings
    are owned by ``scripts.run_historical`` rather than ``app.main``.
    """

    mode: SimulationMode
    timezone: ZoneInfo
    start_at: datetime | None
    end_at: datetime | None
    seed: int | None
    time_scale: float
    backend_url: str
    request_timeout: float
    scenario: str
    run_id: str | None

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Settings:
        values = os.environ if environ is None else environ
        mode = _parse_mode(values.get("MODE", SimulationMode.REALTIME.value))
        start_at = _parse_datetime(values.get("START_AT"), "START_AT")
        end_at = _parse_datetime(values.get("END_AT"), "END_AT")
        if mode is SimulationMode.HISTORICAL and (start_at is None or end_at is None):
            msg = "START_AT and END_AT are required when MODE=historical"
            raise ValueError(msg)
        if start_at is not None and end_at is not None and start_at > end_at:
            msg = "START_AT must be earlier than or equal to END_AT"
            raise ValueError(msg)
        return cls(
            mode=mode,
            timezone=_parse_timezone(values.get("TIMEZONE", "Asia/Seoul")),
            start_at=start_at,
            end_at=end_at,
            seed=_parse_seed(values.get("SEED")),
            time_scale=_parse_positive_float(
                values.get("TIME_SCALE", "1"), "TIME_SCALE"
            ),
            backend_url=_parse_backend_url(
                values.get("BACKEND_URL", "http://127.0.0.1:8000")
            ),
            request_timeout=_parse_positive_float(
                values.get("REQUEST_TIMEOUT", "5"), "REQUEST_TIMEOUT"
            ),
            scenario=_parse_scenario(values.get("SCENARIO", "normal")),
            run_id=_optional_string(values.get("RUN_ID")),
        )


def _parse_mode(value: str) -> SimulationMode:
    try:
        return SimulationMode(value.lower())
    except ValueError as error:
        msg = "MODE must be either 'historical' or 'realtime'"
        raise ValueError(msg) from error


def _parse_timezone(value: str) -> ZoneInfo:
    try:
        return ZoneInfo(value)
    except ZoneInfoNotFoundError as error:
        msg = f"TIMEZONE is not a valid IANA timezone: {value}"
        raise ValueError(msg) from error


def _parse_datetime(value: str | None, name: str) -> datetime | None:
    if value is None or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        msg = f"{name} must be an ISO-8601 datetime"
        raise ValueError(msg) from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        msg = f"{name} must include timezone information"
        raise ValueError(msg)
    return parsed


def _parse_seed(value: str | None) -> int | None:
    if value is None or not value.strip():
        return None
    try:
        return int(value)
    except ValueError as error:
        msg = "SEED must be an integer"
        raise ValueError(msg) from error


def _parse_positive_float(value: str, name: str) -> float:
    try:
        parsed = float(value)
    except ValueError as error:
        msg = f"{name} must be a positive number"
        raise ValueError(msg) from error
    if parsed <= 0:
        msg = f"{name} must be a positive number"
        raise ValueError(msg)
    return parsed


def _parse_backend_url(value: str) -> str:
    normalized = value.strip().rstrip("/")
    if not normalized.startswith(("http://", "https://")):
        msg = "BACKEND_URL must be an http:// or https:// URL"
        raise ValueError(msg)
    return normalized


def _optional_string(value: str | None) -> str | None:
    if value is None or not value.strip():
        return None
    return value.strip()


def _parse_scenario(value: str) -> str:
    scenario = value.lower()
    try:
        return ScenarioName(scenario).value
    except ValueError as error:
        supported = sorted(item.value for item in ScenarioName)
        msg = f"SCENARIO must be one of: {supported}"
        raise ValueError(msg) from error
