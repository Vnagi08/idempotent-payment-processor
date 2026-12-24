"""Redis down entirely -> degraded mode: still exactly once, via Postgres UNIQUE(event_id).

Real PostgreSQL; the Redis store points at a port where nothing listens, so EVERY
Redis call fails with a connection error (mapped to IdempotencyStoreError).

    delivered 5x in a row, then 10 copies at once
    -> no exception, nothing retried, nothing dead-lettered, all offsets committed
    -> exactly 1 order and 1 processed_events row
    -> a "degraded mode" warning per skipped fast path
"""

from __future__ import annotations

import asyncio
import logging
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime

import pytest
from aiokafka import TopicPartition
from redis.asyncio import Redis

from application.retry import Retrier, RetryPolicy
from application.use_cases.handle_event_message import HandleEventMessage
from application.use_cases.process_payment_event import ProcessingOutcome, ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import FakeConsumer, FakeRecord, InMemoryDeadLetterQueue
from infrastructure.db.session import SessionFactory
from infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from infrastructure.idempotency.redis_store import RedisIdempotencyStore
from infrastructure.messaging.codec import decode_event, encode_event
from interfaces.worker.consumer import PaymentEventMessageHandler, consume_forever

pytestmark = pytest.mark.integration

RowCount = Callable[[str], Awaitable[int]]
TOPIC = "payment-events"

EVENT = PaymentEvent(
    event_id="evt_redis_down",
    type=EventType.PAYMENT_SUCCEEDED,
    amount=Money(1500, "EUR"),
    order_ref="ord_redis_down",
    created_at=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
)


def _closed_port() -> int:
    """A local port with nothing listening (bind, read the number, close)."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


@pytest.fixture
async def dead_redis_store() -> AsyncIterator[RedisIdempotencyStore]:
    client = Redis.from_url(
        f"redis://127.0.0.1:{_closed_port()}/0",
        decode_responses=True,
        socket_connect_timeout=0.5,
        socket_timeout=0.5,
    )
    yield RedisIdempotencyStore(client, lease_ttl_seconds=30, done_ttl_seconds=3600)
    await client.aclose()


async def test_redis_down_sequential_and_concurrent_copies_apply_once(
    session_factory: SessionFactory,
    row_count: RowCount,
    dead_redis_store: RedisIdempotencyStore,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING)
    use_case = ProcessPaymentEvent(dead_redis_store, lambda: SqlAlchemyUnitOfWork(session_factory))
    dlq = InMemoryDeadLetterQueue()
    sleeps: list[float] = []

    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    handler = PaymentEventMessageHandler(
        HandleEventMessage(
            decode=decode_event,
            process=use_case,
            dead_letters=dlq,
            store=dead_redis_store,
            retrier=Retrier(RetryPolicy(3, 0.1, 0.5), sleep=record_sleep),
            lease_poll_seconds=0.1,
        )
    )

    # ---- the same record delivered 5 times through the real consume loop ----------
    records = [FakeRecord(TOPIC, 0, offset, encode_event(EVENT)) for offset in range(5)]
    consumer = FakeConsumer(records)
    await consume_forever(consumer, handler)  # type: ignore[arg-type]

    assert consumer.committed[-1] == {TopicPartition(TOPIC, 0): 5}  # every offset done
    assert sleeps == []  # a Redis outage costs no retries any more
    assert dlq.letters == []

    # ---- 10 more copies at once (e.g. several workers after a rebalance) ----------
    outcomes = await asyncio.gather(*(use_case.execute(EVENT) for _ in range(10)))
    assert set(outcomes) == {ProcessingOutcome.DUPLICATE}

    # ---- exactly once, decided by the database alone --------------------------------
    assert await row_count("orders") == 1
    assert await row_count("processed_events") == 1
    degraded = [r for r in caplog.records if "degraded mode" in r.getMessage()]
    assert len(degraded) == 15
