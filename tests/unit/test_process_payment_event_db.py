"""ProcessPaymentEvent — database behaviour (Day 4), with fake repositories / unit of work."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from application.errors import BusinessRuleViolationError, PermanentError
from application.ports import IdempotencyStoreError, PersistenceUnavailableError, UnitOfWork
from application.use_cases.process_payment_event import ProcessingOutcome, ProcessPaymentEvent
from domain.entities import EventType, OrderStatus, PaymentEvent
from domain.money import Money
from fakes import FakeDatabase, InMemoryIdempotencyStore


def _event(
    event_id: str = "evt_pay_1",
    type_: EventType = EventType.PAYMENT_SUCCEEDED,
    amount: int = 1999,
    order_ref: str = "ord_42",
) -> PaymentEvent:
    return PaymentEvent(
        event_id=event_id,
        type=type_,
        amount=Money(amount, "USD"),
        order_ref=order_ref,
        created_at=datetime(2026, 12, 23, 12, 0, tzinfo=UTC),
    )


def _refund(event_id: str, amount: int, order_ref: str = "ord_42") -> PaymentEvent:
    return _event(event_id, EventType.REFUND_CREATED, amount, order_ref)


@pytest.fixture
def journal() -> list[str]:
    return []


@pytest.fixture
def store(journal: list[str]) -> InMemoryIdempotencyStore:
    return InMemoryIdempotencyStore(journal)


@pytest.fixture
def db(journal: list[str]) -> FakeDatabase:
    return FakeDatabase(journal)


@pytest.fixture
def use_case(store: InMemoryIdempotencyStore, db: FakeDatabase) -> ProcessPaymentEvent:
    return ProcessPaymentEvent(store, db.uow)


# ------------------------------------------------------------------ success path


async def test_payment_creates_paid_order_and_processed_row_in_one_commit(
    use_case: ProcessPaymentEvent, db: FakeDatabase, store: InMemoryIdempotencyStore
) -> None:
    outcome = await use_case.execute(_event())

    assert outcome is ProcessingOutcome.PROCESSED
    order = db.orders["ord_42"]
    assert order.status is OrderStatus.PAID
    assert order.total == Money(1999, "USD")
    assert db.processed_event_ids == ["evt_pay_1"]
    assert db.commits == 1
    assert store.mark_done_calls == ["evt_pay_1"]


async def test_operation_order_is_acquire_then_db_commit_then_mark_done(
    use_case: ProcessPaymentEvent, journal: list[str]
) -> None:
    await use_case.execute(_event())

    assert journal == ["try_acquire", "db_commit", "mark_done"]


async def test_refunds_update_the_order(use_case: ProcessPaymentEvent, db: FakeDatabase) -> None:
    await use_case.execute(_event())

    assert await use_case.execute(_refund("evt_ref_1", 500)) is ProcessingOutcome.PROCESSED
    assert db.orders["ord_42"].status is OrderStatus.PARTIALLY_REFUNDED
    assert db.orders["ord_42"].refunded == Money(500, "USD")

    assert await use_case.execute(_refund("evt_ref_2", 1499)) is ProcessingOutcome.PROCESSED
    assert db.orders["ord_42"].status is OrderStatus.REFUNDED
    assert set(db.refunds) == {"evt_ref_1", "evt_ref_2"}
    assert db.processed_event_ids == ["evt_pay_1", "evt_ref_1", "evt_ref_2"]


# ------------------------------------------------------------------ duplicate via DB


async def test_duplicate_detected_by_unique_constraint_when_redis_has_no_record(
    db: FakeDatabase, journal: list[str]
) -> None:
    # First processing, then Redis "forgets" (flushed / restarted / key expired).
    await ProcessPaymentEvent(InMemoryIdempotencyStore(journal), db.uow).execute(_event())
    journal.clear()
    forgetful_redis = InMemoryIdempotencyStore(journal)

    outcome = await ProcessPaymentEvent(forgetful_redis, db.uow).execute(_event())

    assert outcome is ProcessingOutcome.DUPLICATE
    assert len(db.orders) == 1
    assert db.processed_event_ids == ["evt_pay_1"]  # no second row
    assert db.commits == 1  # nothing new committed
    # The event IS done, so Redis learns it again:
    assert forgetful_redis.mark_done_calls == ["evt_pay_1"]
    assert journal == ["try_acquire", "mark_done"]


# ------------------------------------------------------------------ rollback


async def test_failed_business_write_rolls_back_processed_events_row(
    use_case: ProcessPaymentEvent, db: FakeDatabase, store: InMemoryIdempotencyStore
) -> None:
    db.fail_on_order_add = RuntimeError("insert into orders failed (simulated)")

    with pytest.raises(RuntimeError):
        await use_case.execute(_event())

    assert db.orders == {}
    assert db.processed_event_ids == []  # no row left behind
    assert db.pending_event_ids == set()
    assert db.commits == 0
    assert store.mark_done_calls == []  # not done: a redelivery must retry it
    assert "evt_pay_1" not in store.status  # lease released for the redelivery


async def test_after_rolled_back_failure_the_event_can_be_processed(
    db: FakeDatabase, store: InMemoryIdempotencyStore
) -> None:
    db.fail_on_order_add = RuntimeError("transient")
    with pytest.raises(RuntimeError):
        await ProcessPaymentEvent(store, db.uow).execute(_event())

    db.fail_on_order_add = None
    store.expire("evt_pay_1")
    outcome = await ProcessPaymentEvent(store, db.uow).execute(_event())

    assert outcome is ProcessingOutcome.PROCESSED
    assert db.processed_event_ids == ["evt_pay_1"]
    assert len(db.orders) == 1


# ------------------------------------------------------------------ business rules


@pytest.mark.parametrize(
    ("setup", "event"),
    [
        pytest.param([], _refund("evt_ref_x", 100, order_ref="ord_missing"), id="unknown-order"),
        pytest.param([_event()], _refund("evt_ref_big", 5000), id="over-refund"),
        pytest.param([_event()], _event("evt_pay_again"), id="second-payment-same-order"),
    ],
)
async def test_business_rule_violation_is_permanent_and_nothing_is_written(
    db: FakeDatabase, setup: list[PaymentEvent], event: PaymentEvent
) -> None:
    for prior in setup:
        await ProcessPaymentEvent(InMemoryIdempotencyStore(), db.uow).execute(prior)
    before_orders = {ref: (o.status, o.refunded) for ref, o in db.orders.items()}
    before_processed = list(db.processed_event_ids)
    store = InMemoryIdempotencyStore()

    with pytest.raises(BusinessRuleViolationError) as info:
        await ProcessPaymentEvent(store, db.uow).execute(event)

    assert isinstance(info.value, PermanentError)  # -> dead-letter, never retry
    assert {ref: (o.status, o.refunded) for ref, o in db.orders.items()} == before_orders
    assert db.processed_event_ids == before_processed
    assert store.mark_done_calls == []
    # The lease is kept: the caller dead-letters the event, THEN marks it dead.
    assert store.status[event.event_id] == "processing"
    assert store.journal[-1] != "release"


# ------------------------------------------------------------------ transient failures


async def test_transient_db_failure_releases_the_lease_and_writes_nothing(
    use_case: ProcessPaymentEvent,
    db: FakeDatabase,
    store: InMemoryIdempotencyStore,
    journal: list[str],
) -> None:
    db.fail_next_commits = [PersistenceUnavailableError("postgres gone (simulated)")]

    with pytest.raises(PersistenceUnavailableError):
        await use_case.execute(_event())

    assert journal == ["try_acquire", "db_commit_failed", "db_rollback", "release"]
    assert db.orders == {}
    assert db.processed_event_ids == []
    assert "evt_pay_1" not in store.status  # released: a retry needn't wait the TTL


async def test_retry_right_after_transient_failure_processes_the_event(
    use_case: ProcessPaymentEvent, db: FakeDatabase, store: InMemoryIdempotencyStore
) -> None:
    db.fail_next_commits = [PersistenceUnavailableError("postgres gone (simulated)")]
    with pytest.raises(PersistenceUnavailableError):
        await use_case.execute(_event())

    outcome = await use_case.execute(_event())  # no expire() needed

    assert outcome is ProcessingOutcome.PROCESSED
    assert len(db.orders) == 1
    assert store.status["evt_pay_1"] == "done"


async def test_mark_done_failing_after_commit_releases_lease_then_db_detects_duplicate(
    use_case: ProcessPaymentEvent, db: FakeDatabase, store: InMemoryIdempotencyStore
) -> None:
    store.fail_next("mark_done", IdempotencyStoreError("redis timeout (simulated)"))

    # Not raised: the effect is durable, so this IS processed (degraded, not failed).
    assert await use_case.execute(_event()) is ProcessingOutcome.PROCESSED
    assert len(db.orders) == 1  # the effect DID commit
    assert "evt_pay_1" not in store.status  # lease released

    outcome = await use_case.execute(_event())

    assert outcome is ProcessingOutcome.DUPLICATE  # UNIQUE(event_id) caught it
    assert len(db.orders) == 1
    assert store.status["evt_pay_1"] == "done"


async def test_release_never_deletes_another_workers_lease(
    db: FakeDatabase, store: InMemoryIdempotencyStore
) -> None:
    async def apply_while_our_lease_is_lost(uow: UnitOfWork, event: PaymentEvent) -> None:
        store.expire(event.event_id)  # our lease's TTL ran out mid-transaction...
        await store.try_acquire(event.event_id)  # ...and another worker took the key
        raise PersistenceUnavailableError("timeout (simulated)")

    with pytest.raises(PersistenceUnavailableError):
        await ProcessPaymentEvent(store, db.uow, apply_while_our_lease_is_lost).execute(_event())

    # Compare-and-delete saw a different token and left the other worker's lease alone.
    assert store.status["evt_pay_1"] == "processing"
    assert store.tokens["evt_pay_1"] == "tok2"


async def test_redis_down_during_release_still_raises_the_original_error(
    use_case: ProcessPaymentEvent, db: FakeDatabase, store: InMemoryIdempotencyStore
) -> None:
    db.fail_next_commits = [PersistenceUnavailableError("postgres gone (simulated)")]
    store.fail_next("release", IdempotencyStoreError("redis gone too (simulated)"))

    with pytest.raises(PersistenceUnavailableError):  # not the release error
        await use_case.execute(_event())

    assert store.status["evt_pay_1"] == "processing"  # left to expire by TTL


# ------------------------------------------------------------------ dead marker


async def test_dead_lettered_event_is_skipped(
    use_case: ProcessPaymentEvent, db: FakeDatabase, store: InMemoryIdempotencyStore
) -> None:
    store.status["evt_pay_1"] = "dead"

    outcome = await use_case.execute(_event())

    assert outcome is ProcessingOutcome.DEAD
    assert db.orders == {}
    assert db.commits == 0
