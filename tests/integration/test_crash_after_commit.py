"""Crash AFTER the DB commit but BEFORE mark_done — the gap Redis alone can't close.

Real PostgreSQL + real Redis (lease TTL 3 s), real worker handler and consume loop
(a fake Kafka consumer supplies the record and records offset commits).

    delivery 1:  try_acquire OK -> DB commit (order created) -> CRASH before mark_done
                 -> exception escapes the consume loop -> offset NOT committed
    redelivery:  lease still held -> IN_PROGRESS -> wait (no commit)
                 lease expires    -> try_acquire OK -> DB: UNIQUE(event_id) violated
                 -> DUPLICATE -> mark_done -> offset committed
    result:      exactly 1 order, 1 processed_events row, Redis says "done"
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime

import pytest
from aiokafka import TopicPartition
from redis.asyncio import Redis

from application.ports import IdempotencyStatus
from application.retry import Retrier, RetryPolicy
from application.use_cases.handle_event_message import HandleEventMessage
from application.use_cases.process_payment_event import ProcessPaymentEvent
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
# Long enough that a slow first delivery (cold containers) doesn't outlive the lease
# before we can observe it orphaned; short enough to keep the test quick.
LEASE_TTL_SECONDS = 3
TOPIC = "payment-events"

EVENT = PaymentEvent(
    event_id="evt_crash_after_commit",
    type=EventType.PAYMENT_SUCCEEDED,
    amount=Money(4200, "EUR"),
    order_ref="ord_crash_1",
    created_at=datetime(2026, 12, 23, 15, 0, tzinfo=UTC),
)
RECORD = FakeRecord(TOPIC, partition=0, offset=7, value=encode_event(EVENT))


class SimulatedCrashError(Exception):
    """Stands for the worker process dying at this exact point."""


class CrashBeforeMarkDone(RedisIdempotencyStore):
    """Real Redis store whose first mark_done 'crashes' the worker.

    It also counts how often a caller found the lease still held ("processing"):
    proof that the redelivery waited for the orphaned lease, without timing it.
    """

    crashes_left = 1
    lease_seen_held = 0

    async def get_status(self, event_id: str) -> IdempotencyStatus | None:
        status = await super().get_status(event_id)
        if status == "processing":
            self.lease_seen_held += 1
        return status

    async def mark_done(self, event_id: str) -> None:
        if self.crashes_left > 0:
            self.crashes_left -= 1
            raise SimulatedCrashError("worker died after DB commit, before mark_done")
        await super().mark_done(event_id)


@pytest.fixture
async def redis_client(redis_url: str) -> AsyncIterator[Redis]:
    client = Redis.from_url(redis_url, decode_responses=True)
    await client.flushdb()
    yield client
    await client.aclose()


async def test_crash_after_db_commit_before_mark_done_still_yields_one_order(
    session_factory: SessionFactory, row_count: RowCount, redis_client: Redis
) -> None:
    store = CrashBeforeMarkDone(redis_client, LEASE_TTL_SECONDS, done_ttl_seconds=3600)
    use_case = ProcessPaymentEvent(store, lambda: SqlAlchemyUnitOfWork(session_factory))
    handler = PaymentEventMessageHandler(
        HandleEventMessage(
            decode=decode_event,
            process=use_case,
            dead_letters=InMemoryDeadLetterQueue(),
            store=store,
            # The simulated crash is unclassified: never retried, escapes uncommitted.
            retrier=Retrier(RetryPolicy(3, 0.1, 0.5)),
            lease_poll_seconds=0.2,
        )
    )

    # ---- delivery 1: effect committed, then the worker dies -----------------------
    first_delivery = FakeConsumer([RECORD])
    with pytest.raises(SimulatedCrashError):
        await consume_forever(first_delivery, handler)  # type: ignore[arg-type]

    assert first_delivery.committed == []  # Kafka offset NOT committed
    assert await row_count("orders") == 1  # but the effect IS in the database
    assert await row_count("processed_events") == 1
    assert await store.get_status(EVENT.event_id) == "processing"  # orphaned lease

    # ---- redelivery of the same record (e.g. after restart / rebalance) ------------
    store.lease_seen_held = 0  # count only what the redelivery observes
    redelivery = FakeConsumer([RECORD])
    await consume_forever(redelivery, handler)  # type: ignore[arg-type]

    # It found the orphaned lease held (IN_PROGRESS) and waited for it to expire
    # before it could check the DB. A condition, not a stopwatch: elapsed time depends
    # on how long delivery 1 took, which a busy CI runner makes unpredictable.
    assert store.lease_seen_held >= 1
    # The DB's UNIQUE(event_id) recognised the duplicate: no second order.
    assert await row_count("orders") == 1
    assert await row_count("processed_events") == 1
    # ...then mark_done, then the offset commit (next offset to read = 8).
    assert await store.get_status(EVENT.event_id) == "done"
    assert redelivery.committed == [{TopicPartition(TOPIC, 0): RECORD.offset + 1}]
