"""ProcessPaymentEvent against a real PostgreSQL (schema from the Alembic migration).

Redis is deliberately bypassed: every delivery gets a fresh, empty idempotency store,
so ONLY the database's UNIQUE(event_id) can stop duplicates.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import pytest

from application.ports import UnitOfWork
from application.use_cases.apply_payment_event import apply_payment_event
from application.use_cases.process_payment_event import (
    ApplyEvent,
    ProcessingOutcome,
    ProcessPaymentEvent,
)
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import InMemoryIdempotencyStore
from infrastructure.db.session import SessionFactory
from infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork

pytestmark = pytest.mark.integration

RowCount = Callable[[str], Awaitable[int]]

EVENT = PaymentEvent(
    event_id="evt_int_1",
    type=EventType.PAYMENT_SUCCEEDED,
    amount=Money(1999, "USD"),
    order_ref="ord_int_1",
    created_at=datetime(2026, 12, 23, 12, 0, tzinfo=UTC),
)


def _use_case(
    session_factory: SessionFactory, apply: ApplyEvent = apply_payment_event
) -> ProcessPaymentEvent:
    # Fresh store per delivery = Redis remembers nothing.
    return ProcessPaymentEvent(
        InMemoryIdempotencyStore(), lambda: SqlAlchemyUnitOfWork(session_factory), apply
    )


async def test_same_event_twice_gives_one_order_and_one_processed_row(
    session_factory: SessionFactory, row_count: RowCount
) -> None:
    first = await _use_case(session_factory).execute(EVENT)
    second = await _use_case(session_factory).execute(EVENT)

    assert (first, second) == (ProcessingOutcome.PROCESSED, ProcessingOutcome.DUPLICATE)
    assert await row_count("orders") == 1
    assert await row_count("processed_events") == 1


async def test_concurrent_deliveries_in_separate_transactions_commit_once(
    session_factory: SessionFactory, row_count: RowCount
) -> None:
    outcomes = await asyncio.gather(*(_use_case(session_factory).execute(EVENT) for _ in range(10)))

    # Postgres made the other INSERTs into processed_events wait on the unique
    # index, then failed them once the first transaction committed.
    assert Counter(outcomes) == {
        ProcessingOutcome.PROCESSED: 1,
        ProcessingOutcome.DUPLICATE: 9,
    }
    assert await row_count("orders") == 1
    assert await row_count("processed_events") == 1


async def test_failure_after_business_write_rolls_back_everything(
    session_factory: SessionFactory, row_count: RowCount
) -> None:
    async def write_order_then_fail(uow: UnitOfWork, event: PaymentEvent) -> None:
        await apply_payment_event(uow, event)  # INSERT orders ... (flushed)
        raise RuntimeError("crash after the business write (simulated)")

    with pytest.raises(RuntimeError):
        await _use_case(session_factory, write_order_then_fail).execute(EVENT)

    assert await row_count("orders") == 0
    assert await row_count("processed_events") == 0  # nothing left behind

    # ...and the event can still be processed afterwards.
    assert await _use_case(session_factory).execute(EVENT) is ProcessingOutcome.PROCESSED
    assert await row_count("orders") == 1
