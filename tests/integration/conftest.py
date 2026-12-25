"""Integration fixtures: real PostgreSQL, Redis and Redpanda in Docker (testcontainers)."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from infrastructure.db.session import SessionFactory, create_session_factory

if TYPE_CHECKING:
    from testcontainers.community.postgres import PostgresContainer

ROOT = Path(__file__).resolve().parents[2]
REDPANDA_IMAGE = "docker.redpanda.com/redpandadata/redpanda:v24.2.7"  # same as compose


def _docker_available() -> bool:
    try:
        import docker

        docker.from_env().ping()
    except Exception:
        return False
    return True


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    integration = [item for item in items if "integration" in item.keywords]
    if integration and not _docker_available():
        # Locally, no Docker means skip. In CI (REQUIRE_DOCKER=1) it must fail instead:
        # a green run with every integration test skipped would prove nothing.
        if os.environ.get("REQUIRE_DOCKER") == "1":
            raise pytest.UsageError("REQUIRE_DOCKER=1 but Docker is not reachable")
        skip = pytest.mark.skip(reason="Docker is not running (needed for testcontainers)")
        for item in integration:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def postgres_container() -> Iterator[PostgresContainer]:
    """The running container itself — tests may pause/unpause it to simulate outages."""
    from testcontainers.community.postgres import PostgresContainer

    with PostgresContainer("postgres:16-alpine", driver="asyncpg") as pg:
        # Build the schema with the REAL migrations — this also tests them.
        config = Config(str(ROOT / "alembic.ini"))
        config.set_main_option("script_location", str(ROOT / "migrations"))
        config.attributes["database_url"] = pg.get_connection_url()
        command.upgrade(config, "head")
        yield pg


@pytest.fixture(scope="session")
def postgres_url(postgres_container: PostgresContainer) -> str:
    return str(postgres_container.get_connection_url())


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    from testcontainers.community.redis import RedisContainer

    with RedisContainer("redis:7-alpine") as redis:
        host = redis.get_container_host_ip()
        port = redis.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"


@pytest.fixture(scope="session")
def kafka_bootstrap() -> Iterator[str]:
    from testcontainers.community.kafka import RedpandaContainer

    with RedpandaContainer(REDPANDA_IMAGE) as redpanda:
        yield str(redpanda.get_bootstrap_server())


@pytest.fixture
async def engine(postgres_url: str) -> AsyncIterator[AsyncEngine]:
    # Function-scoped: asyncpg connections belong to the event loop that made them.
    engine = create_async_engine(postgres_url)
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE orders, refunds, processed_events RESTART IDENTITY"))
    yield engine
    await engine.dispose()


@pytest.fixture
def session_factory(engine: AsyncEngine) -> SessionFactory:
    return create_session_factory(engine)


RowCount = Callable[[str], Awaitable[int]]
TABLES = frozenset({"orders", "refunds", "processed_events"})


@pytest.fixture
def row_count(engine: AsyncEngine) -> RowCount:
    """`await row_count("orders")` -> number of committed rows in that table."""

    async def _count(table: str) -> int:
        if table not in TABLES:
            raise ValueError(table)
        async with engine.connect() as conn:
            result = await conn.execute(text(f"SELECT count(*) FROM {table}"))  # noqa: S608
            return int(result.scalar_one())

    return _count
