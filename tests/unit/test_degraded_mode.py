"""Degraded mode: Redis unavailable -> skip the fast path, the database decides.

Exactly-once must survive without Redis, because UNIQUE(event_id) in Postgres is the
source of truth. What we lose is only the cheap duplicate check.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime

import pytest
from prometheus_client import CollectorRegistry

from application.ports import IdempotencyStoreError
from application.use_cases.process_payment_event import ProcessingOutcome, ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import FakeDatabase, InMemoryIdempotencyStore
from infrastructure.metrics import PrometheusMetrics

DOWN = IdempotencyStoreError("redis: connection refused (simulated)")


def _event(event_id: str = "evt_1") -> PaymentEvent:
    return PaymentEvent(
        event_id=event_id,
        type=EventType.PAYMENT_SUCCEEDED,
        amount=Money(1999, "USD"),
        order_ref="ord_1",
        created_at=datetime(2026, 12, 24, 8, 0, tzinfo=UTC),
    )


async def test_try_acquire_down_processes_through_the_database(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store, db = InMemoryIdempotencyStore(), FakeDatabase()
    store.fail_next("try_acquire", DOWN)
    registry = CollectorRegistry()
    use_case = ProcessPaymentEvent(store, db.uow, metrics=PrometheusMetrics(registry))

    with caplog.at_level(logging.WARNING):
        outcome = await use_case.execute(_event())

    assert outcome is ProcessingOutcome.PROCESSED
    assert db.processed_event_ids == ["evt_1"]
    assert store.status["evt_1"] == "done"  # mark_done worked again: Redis came back
    assert "degraded mode" in caplog.text
    assert registry.get_sample_value("redis_unavailable_total", {"operation": "try_acquire"}) == 1


async def test_get_status_down_falls_back_to_the_database_duplicate_check() -> None:
    store, db = InMemoryIdempotencyStore(), FakeDatabase()
    use_case = ProcessPaymentEvent(store, db.uow)
    await use_case.execute(_event())
    # A copy arrives; try_acquire sees "done" (returns None), then Redis dies.
    store.fail_next("get_status", DOWN)

    outcome = await use_case.execute(_event())

    assert outcome is ProcessingOutcome.DUPLICATE  # UNIQUE(event_id) said so
    assert len(db.orders) == 1


async def test_redis_fully_down_concurrent_copies_still_apply_once() -> None:
    store, db = InMemoryIdempotencyStore(), FakeDatabase()
    for method in ("try_acquire", "get_status", "mark_done", "release"):
        store.fail_next(method, DOWN, times=100)
    use_case = ProcessPaymentEvent(store, db.uow)

    outcomes = await asyncio.gather(*(use_case.execute(_event()) for _ in range(10)))

    assert sorted(outcomes) == sorted(
        [ProcessingOutcome.PROCESSED] + [ProcessingOutcome.DUPLICATE] * 9
    )
    assert len(db.orders) == 1
    assert db.processed_event_ids == ["evt_1"]


async def test_mark_done_down_is_a_warning_not_a_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store, db = InMemoryIdempotencyStore(), FakeDatabase()
    store.fail_next("mark_done", DOWN)

    with caplog.at_level(logging.WARNING):
        outcome = await ProcessPaymentEvent(store, db.uow).execute(_event())

    assert outcome is ProcessingOutcome.PROCESSED
    assert "could not mark event done" in caplog.text
    assert "evt_1" not in store.status  # lease released instead of left 'processing'
