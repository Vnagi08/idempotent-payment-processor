"""Crash loop -> the poison pill is parked as CrashLoop, the partition moves on.

The REAL supervised worker (run_supervised -> run_worker) against Redpanda, Postgres
and Redis, MAX_DELIVERIES = 3.

    offset 0  evt_poison  order_ref of 300 chars: decodes fine, but Postgres rejects it
              (VARCHAR(255), SQLSTATE 22001). Not transient, not a business rule:
              unclassified -> the worker crashes, offset 0 stays uncommitted.
              delivery 1, 2, 3: crash -> supervisor restarts the worker (backoff)
              delivery 4: count 4 > 3 -> DLQ error_type=CrashLoop -> mark dead -> commit
    offset 1  evt_after   a normal payment -> processed (the partition is unblocked)
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from prometheus_client import CollectorRegistry
from redis.asyncio import Redis

from domain.entities import EventType, PaymentEvent
from domain.money import Money
from infrastructure.config import (
    DatabaseSettings,
    IdempotencySettings,
    KafkaSettings,
    RedisSettings,
    RetrySettings,
    WorkerSettings,
)
from infrastructure.messaging.codec import encode_event
from infrastructure.metrics import PrometheusMetrics
from interfaces.worker.consumer import run_supervised

pytestmark = pytest.mark.integration

RowCount = Callable[[str], Awaitable[int]]
MAX_DELIVERIES = 3


def _payment(event_id: str, order_ref: str) -> bytes:
    return encode_event(
        PaymentEvent(
            event_id=event_id,
            type=EventType.PAYMENT_SUCCEEDED,
            amount=Money(700, "EUR"),
            order_ref=order_ref,
            created_at=datetime(2026, 12, 24, 11, 0, tzinfo=UTC),
        )
    )


@pytest.fixture
async def names(kafka_bootstrap: str) -> AsyncIterator[dict[str, str]]:
    suffix = uuid.uuid4().hex[:8]
    n = {"main": f"crash-{suffix}", "dlq": f"crash-{suffix}-dlq", "group": f"g-{suffix}"}
    admin = AIOKafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(n["main"], 1, 1), NewTopic(n["dlq"], 1, 1)], timeout_ms=10_000
        )
        n["suffix"] = suffix
        yield n
    finally:
        await admin.close()


async def _committed(bootstrap: str, group: str, topic: str) -> int | None:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        offsets = await admin.list_consumer_group_offsets(group)
    finally:
        await admin.close()
    meta = offsets.get(TopicPartition(topic, 0))
    return None if meta is None or meta.offset < 0 else meta.offset


async def _dlq_headers(bootstrap: str, topic: str) -> list[dict[str, str]]:
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    await consumer.start()
    try:
        tp = TopicPartition(topic, 0)
        consumer.assign([tp])
        await consumer.seek_to_beginning(tp)
        end = (await consumer.end_offsets([tp]))[tp]
        out: list[dict[str, str]] = []
        while await consumer.position(tp) < end:
            for records in (await consumer.getmany(tp, timeout_ms=1000)).values():
                out.extend({k: v.decode() for k, v in r.headers} for r in records)
        return out
    finally:
        await consumer.stop()


async def test_event_that_always_crashes_the_worker_is_dead_lettered_as_crash_loop(
    kafka_bootstrap: str,
    names: dict[str, str],
    postgres_url: str,
    redis_url: str,
    row_count: RowCount,
) -> None:
    poison_id, next_id = f"evt_poison_{names['suffix']}", f"evt_after_{names['suffix']}"
    producer = AIOKafkaProducer(bootstrap_servers=kafka_bootstrap, acks="all")
    await producer.start()
    try:
        await producer.send_and_wait(names["main"], _payment(poison_id, "o" * 300))
        await producer.send_and_wait(names["main"], _payment(next_id, f"ord_{names['suffix']}"))
    finally:
        await producer.stop()

    settings = WorkerSettings(
        _env_file=None,
        max_deliveries=MAX_DELIVERIES,
        kafka=KafkaSettings(
            _env_file=None,
            bootstrap_servers=kafka_bootstrap,
            topic=names["main"],
            dlq_topic=names["dlq"],
            consumer_group=names["group"],
        ),
        redis=RedisSettings(_env_file=None, url=redis_url),
        database=DatabaseSettings(_env_file=None, url=postgres_url),
        idempotency=IdempotencySettings(_env_file=None, lease_poll_seconds=0.2),
        retry=RetrySettings(
            _env_file=None, max_attempts=3, base_delay_seconds=0.1, max_delay_seconds=0.5
        ),
    )
    registry = CollectorRegistry()
    stop = asyncio.Event()
    worker = asyncio.create_task(
        run_supervised(
            settings,
            stop,
            PrometheusMetrics(registry),
            restart_base_delay=0.1,
            restart_max_delay=0.5,
        )
    )
    deadline = time.monotonic() + 120
    try:
        while await _committed(kafka_bootstrap, names["group"], names["main"]) != 2:
            assert not worker.done(), f"supervisor exited: {worker.exception()!r}"
            assert time.monotonic() < deadline, "offset 2 never committed"
            await asyncio.sleep(0.25)
    finally:
        stop.set()
        await worker

    # Crashed exactly MAX_DELIVERIES times, then the guard parked the event.
    assert registry.get_sample_value("worker_crashes_total") == MAX_DELIVERIES
    [headers] = await _dlq_headers(kafka_bootstrap, names["dlq"])
    assert headers["error_type"] == "CrashLoop"
    assert headers["event_id"] == poison_id
    assert headers["attempts"] == str(MAX_DELIVERIES)
    assert headers["original_offset"] == "0"
    assert registry.get_sample_value("dlq_total", {"error_type": "CrashLoop"}) == 1

    # The next event on the partition was processed.
    assert await row_count("orders") == 1
    assert await row_count("processed_events") == 1

    redis = Redis.from_url(redis_url, decode_responses=True)
    try:
        assert await redis.get(f"idem:{poison_id}") == "dead"  # copies: ALREADY_DEAD
        assert await redis.exists(f"deliveries:{poison_id}") == 0  # count cleared
    finally:
        await redis.aclose()
