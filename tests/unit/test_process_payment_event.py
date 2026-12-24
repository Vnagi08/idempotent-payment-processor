"""ProcessPaymentEvent — Redis-layer behaviour (Day 3), with a fake database."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from application.ports import Lease, UnitOfWork
from application.use_cases.process_payment_event import ProcessingOutcome, ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import FakeDatabase, InMemoryIdempotencyStore


@pytest.fixture
def event() -> PaymentEvent:
    return PaymentEvent(
        event_id="evt_1",
        type=EventType.PAYMENT_SUCCEEDED,
        amount=Money(1999, "USD"),
        order_ref="ord_42",
        created_at=datetime(2026, 12, 23, 10, 0, tzinfo=UTC),
    )


class CountingApply:
    """Stands in for the event's real effect; counts how often it ran."""

    def __init__(self, fail: bool = False) -> None:
        self.applied: list[str] = []
        self.fail = fail

    async def __call__(self, uow: UnitOfWork, event: PaymentEvent) -> None:
        if self.fail:
            raise RuntimeError("effect failed (simulated)")
        self.applied.append(event.event_id)


def _use_case(store: InMemoryIdempotencyStore, apply: CountingApply) -> ProcessPaymentEvent:
    return ProcessPaymentEvent(store, FakeDatabase().uow, apply)


async def test_first_delivery_is_processed_and_marked_done(event: PaymentEvent) -> None:
    store, apply = InMemoryIdempotencyStore(), CountingApply()

    outcome = await _use_case(store, apply).execute(event)

    assert outcome is ProcessingOutcome.PROCESSED
    assert apply.applied == ["evt_1"]
    assert store.mark_done_calls == ["evt_1"]
    assert await store.get_status("evt_1") == "done"


async def test_second_delivery_is_skipped_as_duplicate(event: PaymentEvent) -> None:
    store, apply = InMemoryIdempotencyStore(), CountingApply()
    use_case = _use_case(store, apply)

    first = await use_case.execute(event)
    second = await use_case.execute(event)

    assert (first, second) == (ProcessingOutcome.PROCESSED, ProcessingOutcome.DUPLICATE)
    assert apply.applied == ["evt_1"]  # effect happened once
    assert store.mark_done_calls == ["evt_1"]


async def test_event_under_another_workers_lease_is_skipped(event: PaymentEvent) -> None:
    store, apply = InMemoryIdempotencyStore(), CountingApply()
    store.status["evt_1"] = "processing"

    outcome = await _use_case(store, apply).execute(event)

    assert outcome is ProcessingOutcome.IN_PROGRESS
    assert apply.applied == []
    assert store.mark_done_calls == []
    assert await store.get_status("evt_1") == "processing"  # untouched


async def test_failed_effect_is_not_marked_done(event: PaymentEvent) -> None:
    store, apply = InMemoryIdempotencyStore(), CountingApply(fail=True)

    with pytest.raises(RuntimeError):
        await _use_case(store, apply).execute(event)

    assert store.mark_done_calls == []
    # The lease stays until its TTL runs out; nobody else can take it meanwhile.
    assert await store.get_status("evt_1") == "processing"


async def test_after_failure_and_lease_expiry_a_redelivery_processes_it(
    event: PaymentEvent,
) -> None:
    store, db = InMemoryIdempotencyStore(), FakeDatabase()
    with pytest.raises(RuntimeError):
        await ProcessPaymentEvent(store, db.uow, CountingApply(fail=True)).execute(event)

    store.expire("evt_1")  # lease TTL elapsed
    apply = CountingApply()
    outcome = await ProcessPaymentEvent(store, db.uow, apply).execute(event)

    assert outcome is ProcessingOutcome.PROCESSED
    assert apply.applied == ["evt_1"]
    assert store.mark_done_calls == ["evt_1"]


async def test_lease_expiring_between_acquire_and_status_check_is_in_progress(
    event: PaymentEvent,
) -> None:
    # try_acquire lost, but by the time we ask why, the key is gone (TTL ran out).
    class ExpiringStore(InMemoryIdempotencyStore):
        async def try_acquire(self, event_id: str) -> Lease | None:
            return None

    outcome = await _use_case(ExpiringStore(), CountingApply()).execute(event)

    assert outcome is ProcessingOutcome.IN_PROGRESS  # retried later, never silently dropped
