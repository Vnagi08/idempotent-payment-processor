"""Poison and rule-breaking events -> DLQ exactly once; offsets committed; worker carries on.

The REAL worker (run_worker: aiokafka consumer + DLQ producer, Redis store,
Postgres unit of work) against Redpanda, Postgres and Redis containers.

    offset 0  b'{"event_id": ...'   malformed JSON        -> DLQ (EventDecodeError)
    offset 1  evt_pay_a  ord_dlq_1  payment               -> order created
    offset 2  evt_pay_b  ord_dlq_1  second payment        -> DLQ (BusinessRuleViolationError)
    offset 3  evt_pay_c  ord_dlq_2  payment               -> order created
  restart, then the provider re-sends evt_pay_b:
    offset 4  evt_pay_b                                   -> skipped: already dead
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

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
from interfaces.worker.consumer import run_worker

pytestmark = pytest.mark.integration

RowCount = Callable[[str], Awaitable[int]]
POISON = b'{"event_id": "evt_broken", "type": '  # truncated JSON


def _payment(event_id: str, order_ref: str) -> bytes:
    return encode_event(
        PaymentEvent(
            event_id=event_id,
            type=EventType.PAYMENT_SUCCEEDED,
            amount=Money(2500, "EUR"),
            order_ref=order_ref,
            created_at=datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
        )
    )


@dataclass
class Topics:
    bootstrap: str
    main: str
    dlq: str
    group: str


@pytest.fixture
async def topics(kafka_bootstrap: str) -> AsyncIterator[Topics]:
    # Unique names: tests never see each other's messages or offsets.
    suffix = uuid.uuid4().hex[:8]
    t = Topics(kafka_bootstrap, f"payments-{suffix}", f"payments-{suffix}-dlq", f"g-{suffix}")
    admin = AIOKafkaAdminClient(bootstrap_servers=kafka_bootstrap)
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(t.main, 1, 1), NewTopic(t.dlq, 1, 1)], timeout_ms=10_000
        )
        yield t
    finally:
        await admin.close()


async def _produce(bootstrap: str, topic: str, *values: bytes) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap, acks="all")
    await producer.start()
    try:
        for value in values:
            await producer.send_and_wait(topic, value)
    finally:
        await producer.stop()


async def _committed(t: Topics) -> int | None:
    admin = AIOKafkaAdminClient(bootstrap_servers=t.bootstrap)
    await admin.start()
    try:
        offsets = await admin.list_consumer_group_offsets(t.group)
    finally:
        await admin.close()
    meta = offsets.get(TopicPartition(t.main, 0))
    return None if meta is None or meta.offset < 0 else meta.offset


async def _read_all(t: Topics) -> list[tuple[bytes, dict[str, str]]]:
    consumer = AIOKafkaConsumer(bootstrap_servers=t.bootstrap, enable_auto_commit=False)
    await consumer.start()
    try:
        tp = TopicPartition(t.dlq, 0)
        consumer.assign([tp])
        await consumer.seek_to_beginning(tp)
        end = (await consumer.end_offsets([tp]))[tp]
        messages: list[tuple[bytes, dict[str, str]]] = []
        while await consumer.position(tp) < end:
            for records in (await consumer.getmany(tp, timeout_ms=1000)).values():
                for r in records:
                    assert r.value is not None
                    headers = {k: v.decode() for k, v in r.headers}
                    messages.append((r.value, headers))
        return messages
    finally:
        await consumer.stop()


def _settings(t: Topics, postgres_url: str, redis_url: str) -> WorkerSettings:
    return WorkerSettings(
        _env_file=None,
        kafka=KafkaSettings(
            _env_file=None,
            bootstrap_servers=t.bootstrap,
            topic=t.main,
            dlq_topic=t.dlq,
            consumer_group=t.group,
        ),
        redis=RedisSettings(_env_file=None, url=redis_url),
        database=DatabaseSettings(_env_file=None, url=postgres_url),
        idempotency=IdempotencySettings(_env_file=None, lease_poll_seconds=0.2),
        retry=RetrySettings(
            _env_file=None, max_attempts=3, base_delay_seconds=0.1, max_delay_seconds=0.5
        ),
    )


async def _run_worker_until_committed(settings: WorkerSettings, t: Topics, offset: int) -> None:
    """Run the real worker until the group has committed `offset`, then stop it cleanly."""
    stop = asyncio.Event()
    worker = asyncio.create_task(run_worker(settings, stop))
    deadline = time.monotonic() + 60
    try:
        while await _committed(t) != offset:
            assert not worker.done(), f"worker exited early: {worker.exception()!r}"
            assert time.monotonic() < deadline, f"offset {offset} never committed"
            await asyncio.sleep(0.25)
    finally:
        stop.set()
        await worker


async def test_poison_and_rule_breaking_events_land_in_dlq_once_and_worker_continues(
    topics: Topics, postgres_url: str, redis_url: str, row_count: RowCount
) -> None:
    settings = _settings(topics, postgres_url, redis_url)
    suffix = topics.group
    pay_a, pay_b, pay_c = (f"evt_pay_{x}_{suffix}" for x in "abc")
    await _produce(
        topics.bootstrap,
        topics.main,
        POISON,
        _payment(pay_a, f"ord_1_{suffix}"),
        _payment(pay_b, f"ord_1_{suffix}"),  # same order: second payment
        _payment(pay_c, f"ord_2_{suffix}"),
    )

    await _run_worker_until_committed(settings, topics, offset=4)

    dead = await _read_all(topics)
    assert len(dead) == 2  # exactly once each
    (poison_value, poison_headers), (rule_value, rule_headers) = dead
    assert poison_value == POISON  # original bytes, unchanged
    assert poison_headers["error_type"] == "EventDecodeError"
    assert poison_headers["original_topic"] == topics.main
    assert poison_headers["original_offset"] == "0"
    assert poison_headers["attempts"] == "1"
    assert poison_headers["event_id"] == ""
    assert rule_value == _payment(pay_b, f"ord_1_{suffix}")
    assert rule_headers["error_type"] == "BusinessRuleViolationError"
    assert "InvalidOrderStateError" in rule_headers["error_message"]
    assert rule_headers["original_offset"] == "2"
    assert rule_headers["event_id"] == pay_b
    datetime.fromisoformat(rule_headers["failed_at"])  # parseable timestamp

    # The worker carried on past both: the two valid payments were processed.
    assert await row_count("orders") == 2
    assert await row_count("processed_events") == 2

    # ---- restart + the provider re-sends the rejected event --------------------------
    await _produce(topics.bootstrap, topics.main, _payment(pay_b, f"ord_1_{suffix}"))
    await _run_worker_until_committed(settings, topics, offset=5)

    assert len(await _read_all(topics)) == 2  # nothing redelivered, nothing re-dead-lettered
    assert await row_count("orders") == 2
