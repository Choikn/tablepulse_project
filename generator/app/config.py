"""Configuration for the realtime pipeline test producer entry point."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from app.corruption.common import AVRO_TYPES, CorruptionType


class SimulationMode(StrEnum):
    """Recognized mode values during the transition to an explicit runner."""

    # Retained so existing environment files receive an actionable app.main
    # error instead of an "unsupported MODE" parsing error.  A future explicit
    # Historical runner, not app.main, will own this mode.
    HISTORICAL = "historical"
    REALTIME = "realtime"


@dataclass(frozen=True, slots=True)
class Settings:
    """Validated runtime settings.

    ``app.main`` consumes the realtime settings only.  Historical fields and
    ``MODE=historical`` remain parseable for compatibility until a dedicated
    Historical runner replaces this transitional configuration surface.
    """

    mode: SimulationMode
    timezone: ZoneInfo
    start_at: datetime | None
    end_at: datetime | None
    seed: int | None
    time_scale: float
    serializer: str
    writers: tuple[str, ...]
    log_file: Path | None
    aws_region: str | None
    kinesis_stream_name: str | None
    scenario: str
    corruption_rate: float
    corruption_types: tuple[str, ...]
    include_corruption_label: bool
    run_id: str | None

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Settings:
        """Load runtime settings from an environment mapping."""
        values = os.environ if environ is None else environ
        mode = _parse_mode(values.get("MODE", SimulationMode.REALTIME.value))
        timezone = _parse_timezone(values.get("TIMEZONE", "Asia/Seoul"))
        start_at = _parse_datetime(values.get("START_AT"), "START_AT")
        end_at = _parse_datetime(values.get("END_AT"), "END_AT")
        seed = _parse_seed(values.get("SEED"))
        time_scale = _parse_positive_float(values.get("TIME_SCALE", "1"), "TIME_SCALE")
        serializer = values.get("SERIALIZER", "json").lower()
        writers = _parse_writers(values.get("WRITERS", "stdout"))
        log_file = _parse_path(values.get("LOG_FILE"))
        aws_region = _optional_string(values.get("AWS_REGION"))
        kinesis_stream_name = _optional_string(values.get("KINESIS_STREAM_NAME"))
        scenario = _parse_scenario(values.get("SCENARIO", "normal"))
        corruption_rate = _parse_rate(values.get("CORRUPTION_RATE", "0"))
        corruption_types = _parse_corruption_types(values.get("CORRUPTION_TYPES", ""))
        include_corruption_label = _parse_bool(
            values.get("INCLUDE_CORRUPTION_LABEL", "false"),
            "INCLUDE_CORRUPTION_LABEL",
        )
        run_id = _optional_string(values.get("RUN_ID"))

        if mode is SimulationMode.HISTORICAL and (start_at is None or end_at is None):
            msg = "START_AT and END_AT are required when MODE=historical"
            raise ValueError(msg)
        if start_at is not None and end_at is not None and start_at > end_at:
            msg = "START_AT must be earlier than or equal to END_AT"
            raise ValueError(msg)
        if serializer not in {"json", "avro"}:
            msg = "SERIALIZER must be either 'json' or 'avro'"
            raise ValueError(msg)
        if serializer == "avro":
            unsupported_for_avro = set(corruption_types) - {
                item.value for item in AVRO_TYPES
            }
            if unsupported_for_avro:
                msg = (
                    "CORRUPTION_TYPES not supported for avro: "
                    f"{sorted(unsupported_for_avro)}"
                )
                raise ValueError(msg)
        if "file" in writers and log_file is None:
            msg = "LOG_FILE is required when WRITERS includes 'file'"
            raise ValueError(msg)
        if "kinesis" in writers and (aws_region is None or kinesis_stream_name is None):
            msg = (
                "AWS_REGION and KINESIS_STREAM_NAME are required when WRITERS "
                "includes 'kinesis'"
            )
            raise ValueError(msg)

        return cls(
            mode,
            timezone,
            start_at,
            end_at,
            seed,
            time_scale,
            serializer,
            writers,
            log_file,
            aws_region,
            kinesis_stream_name,
            scenario,
            corruption_rate,
            corruption_types,
            include_corruption_label,
            run_id,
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


def _parse_rate(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as error:
        msg = "CORRUPTION_RATE must be between 0 and 1"
        raise ValueError(msg) from error
    if not 0 <= parsed <= 1:
        msg = "CORRUPTION_RATE must be between 0 and 1"
        raise ValueError(msg)
    return parsed


def _parse_writers(value: str) -> tuple[str, ...]:
    writers = tuple(item.strip().lower() for item in value.split(",") if item.strip())
    if not writers:
        msg = "WRITERS must contain at least one writer"
        raise ValueError(msg)
    unsupported = set(writers) - {"stdout", "file", "kinesis"}
    if unsupported:
        msg = f"unsupported WRITERS values: {sorted(unsupported)}"
        raise ValueError(msg)
    if len(writers) != len(set(writers)):
        msg = "WRITERS must not contain duplicates"
        raise ValueError(msg)
    return writers


def _parse_path(value: str | None) -> Path | None:
    text = _optional_string(value)
    return None if text is None else Path(text)


def _optional_string(value: str | None) -> str | None:
    if value is None or not value.strip():
        return None
    return value.strip()


def _parse_corruption_types(value: str) -> tuple[str, ...]:
    names = tuple(item.strip().lower() for item in value.split(",") if item.strip())
    if len(names) != len(set(names)):
        msg = "CORRUPTION_TYPES must not contain duplicates"
        raise ValueError(msg)
    unsupported = set(names) - {item.value for item in CorruptionType}
    if unsupported:
        msg = f"unsupported CORRUPTION_TYPES: {sorted(unsupported)}"
        raise ValueError(msg)
    return names


def _parse_bool(value: str, name: str) -> bool:
    normalized = value.strip().lower()
    if normalized == "true":
        return True
    if normalized == "false":
        return False
    msg = f"{name} must be either 'true' or 'false'"
    raise ValueError(msg)


def _parse_scenario(value: str) -> str:
    scenario = value.lower()
    supported = {
        "normal",
        "demand_drop",
        "demand_spike",
        "stockout",
        "supplier_delay",
        "temporary_closure",
    }
    if scenario not in supported:
        msg = f"SCENARIO must be one of: {sorted(supported)}"
        raise ValueError(msg)
    return scenario
