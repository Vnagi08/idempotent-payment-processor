"""HandleEventMessage: retries, dead-lettering, and what may be committed — all with fakes."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime

import pytest

from application.errors import RetriesExhaustedError
from application.ports import (
    DeadLetterPublishError,
    IdempotencyStoreError,
    MessageSource,
    PersistenceUnavailableError,
)
from application.retry import Retrier, RetryPolicy
from application.use_cases.handle_event_message import HandleEventMessage, MessageOutcome
from application.use_cases.process_payment_event import ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import FakeDatabase, InMemoryDeadLetterQueue, InMemoryIdempotencyStore
from infrastructure.messaging.codec import decode_event, encode_event

SOURCE = MessageSource("payment-events", partition=1, offset=41)
NOW = datetime(2026, 12, 24, 9, 0, tzinfo=UTC)
MAX_ATTEMPTS = 4


def _event(event_id: str = "evt_1", order_ref: str = "ord_1") -> PaymentEvent:
    return PaymentEvent(
        event_id=event_id,
        type=EventType.PAYMENT_SUCCEEDED,
        amount=Money(1999, "USD"),
        order_ref=order_ref,
        created_at=datetime(2026, 12, 24, 8, 0, tzinfo=UTC),
    )


@dataclass
class World:
    journal: list[str] = field(default_factory=list)
    sleeps: list[float] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.store = InMemoryIdempotencyStore(self.journal)
        self.db = FakeDatabase(self.journal)
        self.dlq = InMemoryDeadLetterQueue(self.journal)

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)

    def handler(self) -> HandleEventMessage:
        return HandleEventMessage(
            decode=decode_event,
            process=ProcessPaymentEvent(self.store, self.db.uow),
            dead_letters=self.dlq,
            store=self.store,
            retrier=Retrier(
                RetryPolicy(MAX_ATTEMPTS, base_delay=0.5, max_delay=4.0),
                sleep=self.sleep,
                random=lambda: 0.5,
            ),
            lease_poll_seconds=0.25,
            sleep=self.sleep,
            clock=lambda: NOW,
        )


@pytest.fixture
def world() -> World:
    return World()


# ------------------------------------------------------------------ happy path


async def test_valid_event_is_processed(world: World) -> None:
    outcome = await world.handler()(encode_event(_event()), SOURCE)

    assert outcome is MessageOutcome.PROCESSED
    assert len(world.db.orders) == 1
    assert world.dlq.letters == []
    assert world.sleeps == []


# ------------------------------------------------------------------ permanent -> DLQ


async def test_poison_message_is_dead_lettered_once_and_never_retried(world: World) -> None:
    outcome = await world.handler()(b"not json at all", SOURCE)

    assert outcome is MessageOutcome.DEAD_LETTERED
    [letter] = world.dlq.letters
    assert letter.payload == b"not json at all"  # original bytes, unchanged
    assert letter.source == SOURCE
    assert letter.error_type == "EventDecodeError"
    assert letter.attempts == 1
    assert letter.event_id is None
    assert letter.failed_at == NOW
    assert world.sleeps == []  # no backoff for permanent errors
    assert world.store.status == {}  # no event_id: nothing to mark


async def test_unknown_event_type_is_dead_lettered(world: World) -> None:
    payload = encode_event(_event()).replace(b"payment.succeeded", b"payment.exploded")

    assert await world.handler()(payload, SOURCE) is MessageOutcome.DEAD_LETTERED
    assert world.dlq.letters[0].error_type == "UnknownEventTypeError"


async def test_second_payment_for_existing_order_is_dead_lettered_then_marked_dead(
    world: World,
) -> None:
    handler = world.handler()
    await handler(encode_event(_event("evt_pay_1")), SOURCE)
    world.journal.clear()

    outcome = await handler(encode_event(_event("evt_pay_2")), SOURCE)

    assert outcome is MessageOutcome.DEAD_LETTERED
    [letter] = world.dlq.letters
    assert letter.error_type == "BusinessRuleViolationError"
    assert "InvalidOrderStateError" in letter.error_message
    assert letter.event_id == "evt_pay_2"
    assert letter.attempts == 1
    assert world.sleeps == []
    # DLQ first, THEN mark dead (then the caller commits the offset).
    assert world.journal == ["try_acquire", "db_rollback", "dlq_publish", "mark_dead"]
    assert world.store.status["evt_pay_2"] == "dead"
    assert len(world.db.orders) == 1  # nothing written for the rejected event
    assert world.db.processed_event_ids == ["evt_pay_1"]


async def test_redelivered_dead_event_is_skipped_not_dead_lettered_again(world: World) -> None:
    handler = world.handler()
    await handler(encode_event(_event("evt_pay_1")), SOURCE)
    await handler(encode_event(_event("evt_pay_2")), SOURCE)  # -> DLQ

    outcome = await handler(encode_event(_event("evt_pay_2")), SOURCE)  # redelivery

    assert outcome is MessageOutcome.ALREADY_DEAD
    assert len(world.dlq.letters) == 1


async def test_dead_letter_records_attempts_when_permanent_follows_transient(
    world: World,
) -> None:
    handler = world.handler()
    await handler(encode_event(_event("evt_pay_1")), SOURCE)
    world.db.fail_next_begins = [PersistenceUnavailableError("postgres blip (simulated)")]

    await handler(encode_event(_event("evt_pay_2")), SOURCE)

    assert world.dlq.letters[0].attempts == 2  # 1 transient failure + 1 permanent


# ------------------------------------------------------------------ transient -> retry


async def test_transient_db_failure_is_retried_until_it_succeeds(world: World) -> None:
    world.db.fail_next_commits = [PersistenceUnavailableError("postgres down")] * 2

    outcome = await world.handler()(encode_event(_event()), SOURCE)

    assert outcome is MessageOutcome.PROCESSED
    assert world.sleeps == [0.25, 0.5]  # full jitter (0.5) x ceilings 0.5, 1.0
    # Each failed attempt released its lease, so the next acquired at once.
    assert world.journal.count("release") == 2
    assert world.journal.count("try_acquire") == 3
    assert len(world.db.orders) == 1
    assert world.dlq.letters == []
    assert world.store.status["evt_1"] == "done"


async def test_redis_down_is_not_retried_the_database_decides(world: World) -> None:
    # Day 6 degraded mode: a Redis outage no longer costs retries (it used to).
    world.store.fail_next("try_acquire", IdempotencyStoreError("redis down"), times=2)
    world.store.fail_next("mark_done", IdempotencyStoreError("redis down"), times=2)
    handler = world.handler()
    payload = encode_event(_event())

    first = await handler(payload, SOURCE)
    second = await handler(payload, SOURCE)  # a duplicate while Redis is still down

    assert (first, second) == (MessageOutcome.PROCESSED, MessageOutcome.DUPLICATE)
    assert world.sleeps == []
    assert len(world.db.orders) == 1  # UNIQUE(event_id) kept it exactly once
    assert world.dlq.letters == []


async def test_retry_stops_at_max_attempts_and_is_not_dead_lettered(world: World) -> None:
    world.db.fail_next_commits = [PersistenceUnavailableError("postgres down")] * 10

    with pytest.raises(RetriesExhaustedError) as info:
        await world.handler()(encode_event(_event()), SOURCE)

    assert info.value.attempts == MAX_ATTEMPTS
    assert world.journal.count("try_acquire") == MAX_ATTEMPTS
    assert len(world.sleeps) == MAX_ATTEMPTS - 1
    assert world.dlq.letters == []  # an outage is not the event's fault
    assert "evt_1" not in world.store.status  # lease released, not marked anything
    assert world.db.orders == {}


async def test_unclassified_error_is_neither_retried_nor_dead_lettered(world: World) -> None:
    world.db.fail_on_order_add = RuntimeError("bug (simulated)")

    with pytest.raises(RuntimeError):
        await world.handler()(encode_event(_event()), SOURCE)

    assert world.sleeps == []
    assert world.dlq.letters == []


# ------------------------------------------------------------------ DLQ publish failures


async def test_dlq_publish_is_retried(world: World) -> None:
    world.dlq.fail_next(DeadLetterPublishError("broker blip"))

    outcome = await world.handler()(b"poison", SOURCE)

    assert outcome is MessageOutcome.DEAD_LETTERED
    assert len(world.dlq.letters) == 1
    assert world.sleeps == [0.25]


async def test_dlq_publish_failing_for_good_raises_and_nothing_is_marked_dead(
    world: World,
) -> None:
    handler = world.handler()
    await handler(encode_event(_event("evt_pay_1")), SOURCE)
    world.dlq.fail_next(DeadLetterPublishError("broker down"), times=10)

    with pytest.raises(RetriesExhaustedError):
        await handler(encode_event(_event("evt_pay_2")), SOURCE)

    assert world.dlq.letters == []
    assert world.store.mark_dead_calls == []  # "dead" only once the DLQ has it
    assert "mark_dead" not in world.journal


async def test_mark_dead_failing_still_counts_as_dead_lettered(world: World) -> None:
    handler = world.handler()
    await handler(encode_event(_event("evt_pay_1")), SOURCE)
    world.store.fail_next("mark_dead", IdempotencyStoreError("redis down"))

    outcome = await handler(encode_event(_event("evt_pay_2")), SOURCE)

    assert outcome is MessageOutcome.DEAD_LETTERED  # the DLQ has it: safe to commit
    assert len(world.dlq.letters) == 1


# ------------------------------------------------------------------ IN_PROGRESS (Day 3)


async def test_in_progress_waits_and_does_not_count_as_an_attempt(world: World) -> None:
    world.store.status["evt_1"] = "processing"  # another worker's lease
    polls = 0

    async def sleep(seconds: float) -> None:
        nonlocal polls
        polls += 1
        world.sleeps.append(seconds)
        if polls == MAX_ATTEMPTS + 2:  # longer than max_attempts...
            world.store.status["evt_1"] = "done"  # ...then the other worker finishes

    world.sleep = sleep  # type: ignore[method-assign]

    outcome = await world.handler()(encode_event(_event()), SOURCE)

    assert outcome is MessageOutcome.DUPLICATE
    assert world.sleeps == [0.25] * (MAX_ATTEMPTS + 2)  # all lease polls, no backoff
    assert world.store.mark_done_calls == []


async def test_in_progress_takes_over_after_lease_expires(world: World) -> None:
    world.store.status["evt_1"] = "processing"  # holder crashed

    async def sleep(seconds: float) -> None:
        world.sleeps.append(seconds)
        world.store.expire("evt_1")

    world.sleep = sleep  # type: ignore[method-assign]

    outcome = await world.handler()(encode_event(_event()), SOURCE)

    assert outcome is MessageOutcome.PROCESSED
    assert world.sleeps == [0.25]
    assert world.store.mark_done_calls == ["evt_1"]
