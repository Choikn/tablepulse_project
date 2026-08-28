"""PostgreSQL connection boundary for D7 operational persistence."""

from __future__ import annotations

import os
from dataclasses import dataclass

from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import Session, sessionmaker


@dataclass(frozen=True, slots=True)
class DatabaseSettings:
    database_url: str

    @classmethod
    def from_env(cls) -> DatabaseSettings:
        database_url = os.getenv("DATABASE_URL")
        if not database_url:
            raise ValueError("DATABASE_URL is required for PostgreSQL bootstrap")
        return cls(database_url)


def create_database_engine(database_url: str) -> Engine:
    """Create the synchronous SQLAlchemy engine used by API and worker phases."""
    return create_engine(database_url, pool_pre_ping=True)


def create_session_factory(database_url: str) -> sessionmaker[Session]:
    return sessionmaker(
        bind=create_database_engine(database_url),
        autoflush=False,
        expire_on_commit=False,
    )
