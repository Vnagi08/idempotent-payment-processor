"""Crash-loop guard: a poison pill is parked after MAX_DELIVERIES crashed deliveries.

The "crash" here is an unclassified exception escaping HandleEventMessage: the
worker would stop without committing and get the same message again on restart.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from application.errors import RetriesExhaustedError
from application.ports import IdempotencyStoreError, MessageSource, PersistenceUnavailableError
from application.retry import Retrier, RetryPolicy
from application.use_cases.handle_event_message import HandleEventMessage, MessageOutcome
from application.use_cases.process_payment_event import ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import (
    FakeDatabase,
    InMemoryDeadLetterQueue,
    InMemoryDeliveryCounter,
    InMemoryIdempotencyStore,
)
from infrastructure.messaging.codec import decode_event, encode_event

SOURCE = MessageSource("payment-events", partition=2, offset=11)
MAX_DELIVERIES = 3
EVENT = PaymentEvent(
    event_id="evt_poison",
    type=EventType.PAYMENT_SUCCEEDED,
    amount=Money(1000, "USD"),
    order_ref="ord_poison",
    created_at=datetime(2026, 12, 24, 8, 0, tzinfo=UTC),
)
PAYLOAD = encode_event(EVENT)


class UnclassifiedBugError(Exception):
    """Unclassified: neither transient nor permanent."""


class Rig:
    def __init__(self) -> None:
        self.store = InMemoryIdempotencyStore()
        self.db = FakeDatabase()
        self.dlq = InMemoryDeadLetterQueue()
        self.counter = InMemoryDeliveryCounter()

        async def no_sleep(_: float) -> None:
            return None

        self.handler = HandleEventMessage(
            decode=decode_event,
            process=ProcessPaymentEvent(self.store, self.db.uow),
            dead_letters=self.dlq,
            store=self.store,
            retrier=Retrier(RetryPolicy(2, 0.1, 0.1), sleep=no_sleep),
            lease_poll_seconds=0.01,
            sleep=no_sleep,
            deliveries=self.counter,
            max_deliveries=MAX_DELIVERIES,
        )

    def crash_on_order_add(self) -> None:
        self.db.fail_on_order_add = UnclassifiedBugError(
            "NoneType has no attribute 'cents' (simulated)"
        )


@pytest.fixture
def rig() -> Rig:
    return Rig()


async def test_poison_pill_is_dead_lettered_as_crash_loop_after_max_deliveries(rig: Rig) -> None:
    rig.crash_on_order_add()

    for _ in range(MAX_DELIVERIES):  # each one "crashes the worker"
        with pytest.raises(UnclassifiedBugError):
            await rig.handler(PAYLOAD, SOURCE)
    outcome = await rig.handler(PAYLOAD, SOURCE)  # delivery MAX_DELIVERIES + 1

    assert outcome is MessageOutcome.DEAD_LETTERED  # -> the caller commits, partition moves on
    [letter] = rig.dlq.letters
    assert letter.error_type == "CrashLoop"
    assert letter.attempts == MAX_DELIVERIES  # deliveries that crashed
    assert letter.event_id == "evt_poison"
    assert letter.payload == PAYLOAD
    assert rig.store.status["evt_poison"] == "dead"  # later copies: ALREADY_DEAD
    assert rig.counter.counts == {}  # final outcome: count forgotten
    assert rig.db.orders == {}


async def test_each_crash_released_its_lease_so_redelivery_need_not_wait(rig: Rig) -> None:
    rig.crash_on_order_add()

    with pytest.raises(UnclassifiedBugError):
        await rig.handler(PAYLOAD, SOURCE)

    assert "evt_poison" not in rig.store.status
    assert rig.counter.counts == {"evt_poison": 1}  # counted: the guard's whole point


async def test_event_that_recovers_before_the_limit_is_processed_and_count_reset(
    rig: Rig,
) -> None:
    rig.crash_on_order_add()
    for _ in range(MAX_DELIVERIES - 1):
        with pytest.raises(UnclassifiedBugError):
            await rig.handler(PAYLOAD, SOURCE)

    rig.db.fail_on_order_add = None  # e.g. a fixed worker was deployed
    outcome = await rig.handler(PAYLOAD, SOURCE)

    assert outcome is MessageOutcome.PROCESSED
    assert rig.dlq.letters == []
    assert rig.counter.counts == {}


async def test_retries_exhausted_does_not_count_against_the_event(rig: Rig) -> None:
    rig.db.fail_next_commits = [PersistenceUnavailableError("postgres down")] * 100

    for _ in range(MAX_DELIVERIES + 2):
        with pytest.raises(RetriesExhaustedError):
            await rig.handler(PAYLOAD, SOURCE)

    # A long outage must not turn healthy events into "poison pills".
    assert rig.counter.counts.get("evt_poison", 0) == 0
    assert rig.dlq.letters == []


async def test_counter_unavailable_skips_the_guard_not_the_message(rig: Rig) -> None:
    rig.counter.fail_next(IdempotencyStoreError("redis down"), times=2)  # increment + reset

    outcome = await rig.handler(PAYLOAD, SOURCE)

    assert outcome is MessageOutcome.PROCESSED
    assert len(rig.db.orders) == 1


async def test_duplicates_of_a_processed_event_never_build_up_a_count(rig: Rig) -> None:
    for _ in range(MAX_DELIVERIES * 3):
        await rig.handler(PAYLOAD, SOURCE)

    assert rig.dlq.letters == []
    assert len(rig.db.orders) == 1
    assert rig.counter.counts == {}
