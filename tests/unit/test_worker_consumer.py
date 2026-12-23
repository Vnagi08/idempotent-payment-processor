from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import CommitFailedError

from application.use_cases.process_payment_event import ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import FakeDatabase, InMemoryIdempotencyStore
from infrastructure.messaging.codec import encode_event
from interfaces.worker.consumer import PaymentEventMessageHandler, consume_forever

TOPIC = "payment-events"


@dataclass
class FakeRecord:
    topic: str
    partition: int
    offset: int
    value: bytes


class FakeConsumer:
    """Yields the given records; optionally rejects the first N commits."""

    def __init__(self, records: list[FakeRecord], reject_first_commits: int = 0) -> None:
        self._records = records
        self._reject = reject_first_commits
        self.committed: list[dict[TopicPartition, int]] = []

    def __aiter__(self) -> AsyncIterator[FakeRecord]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[FakeRecord]:
        for record in self._records:
            yield record

    async def commit(self, offsets: dict[TopicPartition, int]) -> None:
        if self._reject > 0:
            self._reject -= 1
            raise CommitFailedError("group rebalanced (simulated)")
        self.committed.append(offsets)


def _event(event_id: str = "evt_1") -> PaymentEvent:
    return PaymentEvent(
        event_id=event_id,
        type=EventType.PAYMENT_SUCCEEDED,
        amount=Money(100, "USD"),
        order_ref="ord_1",
        created_at=datetime(2026, 12, 22, tzinfo=UTC),
    )


def _record(offset: int, partition: int = 0, value: bytes | None = None) -> FakeRecord:
    data = value if value is not None else encode_event(_event(f"evt_{offset}"))
    return FakeRecord(TOPIC, partition, offset, data)


class RecordingHandler:
    def __init__(self) -> None:
        self.calls: list[tuple[int, int]] = []

    async def __call__(self, value: bytes, partition: int, offset: int) -> None:
        self.calls.append((partition, offset))


# ------------------------------------------------------------ consume loop


async def test_commits_offset_plus_one_after_each_message() -> None:
    consumer = FakeConsumer([_record(0), _record(1)])
    handler = RecordingHandler()

    await consume_forever(consumer, handler)  # type: ignore[arg-type]

    tp = TopicPartition(TOPIC, 0)
    assert handler.calls == [(0, 0), (0, 1)]
    assert consumer.committed == [{tp: 1}, {tp: 2}]


async def test_rejected_commit_after_rebalance_does_not_crash_the_loop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    consumer = FakeConsumer([_record(0), _record(1)], reject_first_commits=1)

    await consume_forever(consumer, RecordingHandler())  # type: ignore[arg-type]

    # First commit rejected (message 0 will be redelivered); loop carried on.
    assert consumer.committed == [{TopicPartition(TOPIC, 0): 2}]
    assert "commit rejected after group rebalance" in caplog.text


# ------------------------------------------------------------ message handler


def _handler(
    store: InMemoryIdempotencyStore,
    on_sleep: Callable[[], None] | None = None,
) -> tuple[PaymentEventMessageHandler, list[float]]:
    sleeps: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        if on_sleep is not None:
            on_sleep()

    sleep: Callable[[float], Awaitable[None]] = fake_sleep
    use_case = ProcessPaymentEvent(store, FakeDatabase().uow)
    return PaymentEventMessageHandler(use_case, 0.5, sleep), sleeps


async def test_first_delivery_is_processed_and_marked_done() -> None:
    store = InMemoryIdempotencyStore()
    handler, sleeps = _handler(store)

    await handler(encode_event(_event()), 0, 0)

    assert store.status == {"evt_1": "done"}
    assert sleeps == []


async def test_duplicate_returns_without_waiting(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="payment_events.worker")
    store = InMemoryIdempotencyStore()
    store.status["evt_1"] = "done"
    handler, sleeps = _handler(store)

    await handler(encode_event(_event()), 0, 1)

    assert sleeps == []
    assert store.mark_done_calls == []
    assert "duplicate skipped event_id=evt_1" in caplog.text


async def test_poison_message_is_skipped() -> None:
    store = InMemoryIdempotencyStore()
    handler, _ = _handler(store)

    await handler(b"not json", 0, 0)

    assert store.status == {}


async def test_in_progress_waits_until_other_worker_finishes() -> None:
    store = InMemoryIdempotencyStore()
    store.status["evt_1"] = "processing"  # another worker holds the lease

    def other_worker_finishes() -> None:
        store.status["evt_1"] = "done"

    handler, sleeps = _handler(store, on_sleep=other_worker_finishes)

    await handler(encode_event(_event()), 0, 0)

    assert sleeps == [0.5]  # waited once, then saw "done"
    assert store.mark_done_calls == []  # we did NOT process it


async def test_in_progress_takes_over_after_lease_expires() -> None:
    store = InMemoryIdempotencyStore()
    store.status["evt_1"] = "processing"  # holder crashed; lease will expire

    handler, sleeps = _handler(store, on_sleep=lambda: store.expire("evt_1"))

    await handler(encode_event(_event()), 0, 0)

    assert sleeps == [0.5]
    assert store.mark_done_calls == ["evt_1"]  # we processed it after expiry
