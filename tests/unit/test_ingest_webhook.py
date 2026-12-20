from __future__ import annotations

from datetime import UTC, datetime

import pytest

from application.ports import EventPublishError
from application.use_cases.ingest_webhook import IngestWebhook
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import InMemoryEventQueue


@pytest.fixture
def event() -> PaymentEvent:
    return PaymentEvent(
        event_id="evt_1",
        type=EventType.PAYMENT_SUCCEEDED,
        amount=Money(1999, "USD"),
        order_ref="ord_42",
        created_at=datetime(2026, 12, 20, 10, 0, tzinfo=UTC),
    )


async def test_publishes_event_to_queue(event: PaymentEvent) -> None:
    queue = InMemoryEventQueue()

    await IngestWebhook(queue).execute(event)

    assert queue.published == [event]


async def test_publish_failure_propagates_and_nothing_is_recorded(event: PaymentEvent) -> None:
    queue = InMemoryEventQueue()
    queue.make_unavailable()

    with pytest.raises(EventPublishError):
        await IngestWebhook(queue).execute(event)

    assert queue.published == []


async def test_same_event_ingested_twice_is_published_twice(event: PaymentEvent) -> None:
    # Documents current behaviour: ingestion does NOT de-duplicate. Duplicates are
    # expected on the queue and must be handled idempotently downstream.
    queue = InMemoryEventQueue()
    use_case = IngestWebhook(queue)

    await use_case.execute(event)
    await use_case.execute(event)

    assert queue.published == [event, event]
