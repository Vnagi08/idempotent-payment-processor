"""Async engine and session factory."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from infrastructure.config import DatabaseSettings

SessionFactory = async_sessionmaker[AsyncSession]


def create_engine(settings: DatabaseSettings) -> AsyncEngine:
    return create_async_engine(
        settings.url,
        pool_size=settings.pool_size,
        # Check a pooled connection is alive before using it (e.g. after a DB restart).
        pool_pre_ping=True,
        # Waiting for a free pooled connection counts as a timeout too.
        pool_timeout=settings.connect_timeout_seconds,
        echo=settings.echo_sql,
        # asyncpg: 	imeout bounds connecting, command_timeout every statement.
        connect_args={
            "timeout": settings.connect_timeout_seconds,
            "command_timeout": settings.command_timeout_seconds,
        },
    )


def create_session_factory(engine: AsyncEngine) -> SessionFactory:
    # expire_on_commit=False: objects stay readable after commit without a reload query.
    return async_sessionmaker(engine, expire_on_commit=False)
