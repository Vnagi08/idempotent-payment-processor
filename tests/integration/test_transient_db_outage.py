"""Postgres outage while processing -> transient failures retried -> recovery -> 1 order.

The Postgres container is PAUSED (frozen: connections hang, nothing answers). With
1 s connect/command timeouts each attempt fails fast as PersistenceUnavailableError,
the lease is released, and the retrier backs off. The injected sleep unpauses the
container on the 2nd retry and waits until Postgres answers again, so the outage
length is deterministic while the failures themselves are real asyncpg timeouts.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest
from redis.asyncio import Redis
from sqlalchemy import exc as sa_exc
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from application.ports import MessageSource
from application.retry import Retrier, RetryPolicy
from application.use_cases.handle_event_message import HandleEventMessage, MessageOutcome
from application.use_cases.process_payment_event import ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import InMemoryDeadLetterQueue
from infrastructure.config import DatabaseSettings
from infrastructure.db.session import create_engine, create_session_factory
from infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from infrastructure.idempotency.redis_store import RedisIdempotencyStore
from infrastructure.messaging.codec import decode_event, encode_event
from waiting import wait_until

if TYPE_CHECKING:
    from testcontainers.community.postgres import PostgresContainer


pytestmark = pytest.mark.integration

RowCount = Callable[[str], Awaitable[int]]
SOURCE = MessageSource("payment-events", 0, 99)
EVENT = PaymentEvent(
    event_id="evt_db_outage",
    type=EventType.PAYMENT_SUCCEEDED,
    amount=Money(1000, "USD"),
    order_ref="ord_db_outage",
    created_at=datetime(2026, 12, 24, 11, 0, tzinfo=UTC),
)
RETRIES_BEFORE_RECOVERY = 2


@pytest.fixture
async def redis_client(redis_url: str) -> AsyncIterator[Redis]:
    client = Redis.from_url(redis_url, decode_responses=True)
    await client.flushdb()
    yield client
    await client.aclose()


async def test_postgres_outage_is_retried_and_recovers_with_exactly_one_order(
    postgres_container: PostgresContainer,
    postgres_url: str,
    redis_client: Redis,
    row_count: RowCount,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)  # 'lease released' is a DEBUG line
    engine = create_engine(
        DatabaseSettings(
            _env_file=None,
            url=postgres_url,
            connect_timeout_seconds=1,
            command_timeout_seconds=1,
        )
    )
    session_factory = create_session_factory(engine)
    store = RedisIdempotencyStore(redis_client, lease_ttl_seconds=30, done_ttl_seconds=3600)
    dlq = InMemoryDeadLetterQueue()
    container = postgres_container.get_wrapped_container()
    retry_sleeps: list[float] = []

    # Separate engine without a pool: probes never reuse a connection broken by the pause.
    probe = create_async_engine(
        postgres_url, poolclass=NullPool, connect_args={"timeout": 1, "command_timeout": 1}
    )

    async def postgres_answers() -> bool:
        try:
            async with probe.connect() as conn:
                await conn.exec_driver_sql("SELECT 1")
        except (OSError, TimeoutError, sa_exc.DBAPIError):
            return False
        return True

    async def sleep_then_maybe_recover(seconds: float) -> None:
        retry_sleeps.append(seconds)
        if len(retry_sleeps) == RETRIES_BEFORE_RECOVERY:
            container.unpause()  # the outage ends...
            # ...but a thawed Postgres is not instantly serving, and the jittered delay
            # below can be ~0 s. Wait until it really answers, so the next attempt
            # meets a working database however slow the machine is.
            await wait_until(postgres_answers, timeout=30, what="Postgres to answer again")
        await asyncio.sleep(seconds)

    handler = HandleEventMessage(
        decode=decode_event,
        process=ProcessPaymentEvent(store, lambda: SqlAlchemyUnitOfWork(session_factory)),
        dead_letters=dlq,
        store=store,
        retrier=Retrier(RetryPolicy(6, base_delay=0.2, max_delay=1.0), sleep_then_maybe_recover),
        lease_poll_seconds=0.2,
    )

    # Warm the pool, so the outage also breaks an existing pooled connection.
    async with engine.connect() as conn:
        await conn.exec_driver_sql("SELECT 1")

    container.pause()  # the outage begins
    try:
        outcome = await handler(encode_event(EVENT), SOURCE)
    finally:
        container.reload()
        if container.status == "paused":
            container.unpause()
        await engine.dispose()
        await probe.dispose()

    assert outcome is MessageOutcome.PROCESSED
    assert len(retry_sleeps) == RETRIES_BEFORE_RECOVERY  # failed twice, then succeeded
    assert "transient failure event_id=evt_db_outage attempt=1/6" in caplog.text
    assert "PersistenceUnavailableError" in caplog.text
    assert "lease released event_id=evt_db_outage released=True" in caplog.text
    assert dlq.letters == []  # an outage is never the event's fault
    assert await row_count("orders") == 1
    assert await row_count("processed_events") == 1
    assert await store.get_status(EVENT.event_id) == "done"
