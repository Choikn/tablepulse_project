"""FastAPI entry point for the Restaurant operational Backend."""

from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

import boto3
from backend.app.api import create_router
from backend.app.bootstrap import bootstrap_from_snapshot
from backend.app.db import create_session_factory
from backend.app.decision.adapters.baseline import (
    AthenaGoldBaselineReader,
    AthenaPointQuery,
)
from backend.app.decision.adapters.operational import PostgresDecisionReferenceReader
from backend.app.decision.adapters.realtime import DynamoDBRealtimePrimitiveReader
from backend.app.decision_api import DecisionApplicationService, create_decision_router
from backend.app.events import (
    EventPublisher,
    FileEventPublisher,
    InMemoryEventPublisher,
)
from backend.app.master_data import (
    BackendMasterData,
    load_master_data,
    load_master_data_from_postgres,
)
from backend.app.postgres_mutation_service import PostgresOperationalMutationService
from backend.app.postgres_read_service import (
    PostgresOperationalReadService,
    PostgresReadinessError,
)
from backend.app.schemas import ErrorResponse
from backend.app.service import OperationalApiError, OperationalStateService
from backend.app.snapshot import HistoricalSnapshot, load_historical_snapshot
from backend.app.state import RuntimeState
from backend.app.storage import FileRuntimeStore
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session, sessionmaker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
GENERATOR_ROOT = PROJECT_ROOT / "generator"


class PersistenceBackend(StrEnum):
    FILE = "file"
    POSTGRES = "postgres"


@dataclass(frozen=True, slots=True)
class BackendSettings:
    master_data_dir: Path
    snapshot_path: Path
    runtime_state_path: Path
    timezone: ZoneInfo
    run_id: str
    bootstrap_mode: str = "if_empty"
    event_publisher: str = "memory"
    event_log_file: Path | None = None
    persistence_backend: PersistenceBackend = PersistenceBackend.FILE
    database_url: str | None = None

    @classmethod
    def from_env(cls) -> BackendSettings:
        bootstrap_mode = os.getenv("BOOTSTRAP_MODE", "if_empty")
        if bootstrap_mode != "if_empty":
            raise ValueError("BOOTSTRAP_MODE must be 'if_empty'")
        event_publisher = os.getenv("EVENT_PUBLISHER", "memory")
        if event_publisher not in {"memory", "file"}:
            raise ValueError("EVENT_PUBLISHER must be 'memory' or 'file'")
        event_log_value = os.getenv("EVENT_LOG_FILE")
        if event_publisher == "file" and not event_log_value:
            raise ValueError("EVENT_LOG_FILE is required when EVENT_PUBLISHER=file")
        persistence_backend = _parse_persistence_backend(
            os.getenv("PERSISTENCE_BACKEND", PersistenceBackend.FILE.value)
        )
        database_url = os.getenv("DATABASE_URL")
        if persistence_backend is PersistenceBackend.POSTGRES and not database_url:
            raise ValueError(
                "DATABASE_URL is required when PERSISTENCE_BACKEND=postgres"
            )
        return cls(
            Path(os.getenv("MASTER_DATA_DIR", GENERATOR_ROOT / "seeds" / "restaurant")),
            Path(os.getenv("SNAPSHOT_PATH", PROJECT_ROOT / "snapshot.json")),
            Path(
                os.getenv(
                    "RUNTIME_STATE_PATH",
                    PROJECT_ROOT
                    / "backend"
                    / "data"
                    / "runtime"
                    / "runtime_state.json",
                )
            ),
            ZoneInfo(os.getenv("TIMEZONE", "Asia/Seoul")),
            os.getenv("RUN_ID", f"backend-{uuid4()}"),
            bootstrap_mode,
            event_publisher,
            Path(event_log_value) if event_log_value else None,
            persistence_backend,
            database_url,
        )


@dataclass(frozen=True, slots=True)
class BackendRuntime:
    master_data: BackendMasterData
    persistence_backend: PersistenceBackend
    snapshot: HistoricalSnapshot | None
    state: RuntimeState | None
    store: FileRuntimeStore | None
    service: OperationalStateService | PostgresOperationalMutationService


def create_app(
    settings: BackendSettings | None = None,
    now: Callable[[], datetime] | None = None,
    publisher: EventPublisher | None = None,
    id_factory: Callable[[], str] | None = None,
) -> FastAPI:
    """Create a ready Backend app by loading Master Data and Runtime State."""
    effective_settings = settings or BackendSettings.from_env()
    if effective_settings.bootstrap_mode != "if_empty":
        raise ValueError("BOOTSTRAP_MODE must be 'if_empty'")
    current_time = now or (lambda: datetime.now(effective_settings.timezone))
    postgres_session_factory = None
    if effective_settings.persistence_backend is PersistenceBackend.POSTGRES:
        if effective_settings.database_url is None:
            raise ValueError(
                "DATABASE_URL is required when PERSISTENCE_BACKEND=postgres"
            )
        postgres_session_factory = create_session_factory(
            effective_settings.database_url
        )
        with postgres_session_factory() as session:
            master_data = load_master_data_from_postgres(session)
    else:
        master_data = load_master_data(effective_settings.master_data_dir)
    runtime = _create_runtime(
        effective_settings,
        master_data,
        current_time,
        publisher,
        id_factory,
        postgres_session_factory,
    )
    app = FastAPI(title="Restaurant Operational Backend")
    app.state.runtime = runtime

    @app.exception_handler(OperationalApiError)
    def operational_error(request: Request, error: OperationalApiError) -> JSONResponse:
        del request
        return JSONResponse(
            status_code=error.status_code,
            content=ErrorResponse(
                code=error.code,
                message=error.message,
                menu_id=error.menu_id,
            ).model_dump(exclude_none=True),
        )

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        if runtime.persistence_backend is PersistenceBackend.POSTGRES:
            try:
                assert isinstance(runtime.service, PostgresOperationalReadService)
                runtime.service.assert_ready()
            except PostgresReadinessError as error:
                raise OperationalApiError(
                    503, "POSTGRES_NOT_READY", error.message
                ) from error
        return {
            "status": "ok",
            "runtime_state": "ready",
            "bootstrap_source": (
                "postgres"
                if runtime.persistence_backend is PersistenceBackend.POSTGRES
                else _file_bootstrap_source(runtime)
            ),
        }

    app.include_router(create_router(runtime.service))
    decision_router = _create_decision_router(runtime, effective_settings, current_time)
    if decision_router is not None:
        app.include_router(decision_router)
    return app


def _create_decision_router(
    runtime: BackendRuntime,
    settings: BackendSettings,
    now: Callable[[], datetime],
):
    """Wire TRE-40 adapters only when production decision settings are present."""
    if runtime.persistence_backend is not PersistenceBackend.POSTGRES:
        return None
    if os.getenv("DECISION_API_ENABLED", "false").lower() in {"0", "false", "no"}:
        return None
    required = {
        "LAKE_BUCKET_NAME": os.getenv("LAKE_BUCKET_NAME"),
        "ATHENA_DATABASE_NAME": os.getenv("ATHENA_DATABASE_NAME"),
        "ATHENA_WORKGROUP_NAME": os.getenv("ATHENA_WORKGROUP_NAME"),
        "REALTIME_TABLE_NAME": os.getenv("REALTIME_TABLE_NAME"),
    }
    if any(value is None for value in required.values()):
        raise ValueError(
            "Decision API requires LAKE_BUCKET_NAME, ATHENA_DATABASE_NAME, "
            "ATHENA_WORKGROUP_NAME, and REALTIME_TABLE_NAME "
            "when DECISION_API_ENABLED=true"
        )
    if not isinstance(runtime.service, PostgresOperationalMutationService):
        return None
    region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
    ddb = boto3.client("dynamodb", region_name=region)
    s3 = boto3.client("s3", region_name=region)
    athena = boto3.client("athena", region_name=region)
    query = AthenaPointQuery(
        athena,
        database=required["ATHENA_DATABASE_NAME"],
        workgroup=required["ATHENA_WORKGROUP_NAME"],
        output_location=(
            f"s3://{required['LAKE_BUCKET_NAME']}/system/athena-query-results/"
        ),
    )
    decision = DecisionApplicationService(
        DynamoDBRealtimePrimitiveReader(
            ddb,
            required["REALTIME_TABLE_NAME"],
        ),
        AthenaGoldBaselineReader(s3, query, bucket=required["LAKE_BUCKET_NAME"]),
        PostgresDecisionReferenceReader(
            create_session_factory(settings.database_url),
        ),
        [ingredient.ingredient_id for ingredient in runtime.master_data.ingredients],
        now=now,
    )
    return create_decision_router(decision)


def _publisher_from_settings(settings: BackendSettings) -> EventPublisher:
    if settings.event_publisher == "memory":
        return InMemoryEventPublisher()
    if settings.event_publisher == "file" and settings.event_log_file is not None:
        return FileEventPublisher(settings.event_log_file)
    raise ValueError("invalid Backend event publisher settings")


def _parse_persistence_backend(value: str) -> PersistenceBackend:
    try:
        return PersistenceBackend(value.lower())
    except ValueError as error:
        raise ValueError("PERSISTENCE_BACKEND must be 'file' or 'postgres'") from error


def _create_runtime(
    settings: BackendSettings,
    master_data: BackendMasterData,
    current_time: Callable[[], datetime],
    publisher: EventPublisher | None,
    id_factory: Callable[[], str] | None,
    postgres_session_factory: sessionmaker[Session] | None = None,
) -> BackendRuntime:
    if settings.persistence_backend is PersistenceBackend.POSTGRES:
        if settings.database_url is None:
            raise ValueError(
                "DATABASE_URL is required when PERSISTENCE_BACKEND=postgres"
            )
        if postgres_session_factory is None:
            postgres_session_factory = create_session_factory(settings.database_url)
        return BackendRuntime(
            master_data,
            PersistenceBackend.POSTGRES,
            None,
            None,
            None,
            PostgresOperationalMutationService(
                master_data,
                postgres_session_factory,
                current_time,
                id_factory,
                settings.run_id,
            ),
        )

    snapshot = load_historical_snapshot(settings.snapshot_path)
    store = FileRuntimeStore(settings.runtime_state_path)
    state = store.load_or_bootstrap(
        lambda: bootstrap_from_snapshot(master_data, snapshot, current_time)
    )
    selected_publisher = publisher or _publisher_from_settings(settings)
    return BackendRuntime(
        master_data,
        PersistenceBackend.FILE,
        snapshot,
        state,
        store,
        OperationalStateService(
            master_data,
            store,
            selected_publisher,
            current_time,
            id_factory,
            settings.run_id,
        ),
    )


def _file_bootstrap_source(runtime: BackendRuntime) -> str:
    if runtime.state is None:
        raise RuntimeError("file runtime has no RuntimeState")
    return runtime.state.bootstrap_source


def main() -> None:
    """Run the configured Backend application for local development."""
    import uvicorn
    from backend.app.logging_utils import uvicorn_kst_log_config
    from uvicorn.config import LOGGING_CONFIG

    uvicorn.run(
        create_app(),
        host="0.0.0.0",
        port=8000,
        log_config=uvicorn_kst_log_config(LOGGING_CONFIG),
    )


if __name__ == "__main__":
    main()
