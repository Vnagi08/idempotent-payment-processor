"""The consume loop: which offsets get committed, and when."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest
from aiokafka import TopicPartition

from application.errors import RetriesExhaustedError
from application.ports import DeadLetterPublishError, MessageSource, PersistenceUnavailableError
from application.retry import Retrier, RetryPolicy
from application.use_cases.handle_event_message import HandleEventMessage
from application.use_cases.process_payment_event import ProcessPaymentEvent
from domain.entities import EventType, PaymentEvent
from domain.money import Money
from fakes import (
    FakeConsumer,
    FakeDatabase,
    FakeRecord,
    InMemoryDeadLetterQueue,
    InMemoryIdempotencyStore,
)
from infrastructure.messaging.codec import decode_event, encode_event
from interfaces.worker.consumer import PaymentEventMessageHandler, consume_forever

TOPIC = "payment-events"
TP = TopicPartition(TOPIC, 0)


def _event(event_id: str) -> PaymentEvent:
    return PaymentEvent(
        event_id=event_id,
        type=EventType.PAYMENT_SUCCEEDED,
        amount=Money(100, "USD"),
        order_ref=f"ord_{event_id}",
        created_at=datetime(2026, 12, 22, tzinfo=UTC),
    )


def _record(offset: int, value: bytes | None = None) -> FakeRecord:
    data = value if value is not None else encode_event(_event(f"evt_{offset}"))
    return FakeRecord(TOPIC, 0, offset, data)


class RecordingHandler:
    def __init__(self) -> None:
        self.calls: list[MessageSource] = []

    async def __call__(self, value: bytes, source: MessageSource) -> None:
        self.calls.append(source)


async def _no_sleep(seconds: float) -> None:
    return None


def _handler(
    dlq: InMemoryDeadLetterQueue, db: FakeDatabase | None = None
) -> PaymentEventMessageHandler:
    store = InMemoryIdempotencyStore()
    return PaymentEventMessageHandler(
        HandleEventMessage(
            decode=decode_event,
            process=ProcessPaymentEvent(store, (db or FakeDatabase()).uow),
            dead_letters=dlq,
            store=store,
            retrier=Retrier(RetryPolicy(3, 0.1, 0.4), sleep=_no_sleep),
            lease_poll_seconds=0.1,
            sleep=_no_sleep,
        )
    )


# ------------------------------------------------------------ consume loop basics


async def test_commits_offset_plus_one_after_each_message() -> None:
    consumer = FakeConsumer([_record(0), _record(1)])
    handler = RecordingHandler()

    await consume_forever(consumer, handler)  # type: ignore[arg-type]

    assert handler.calls == [MessageSource(TOPIC, 0, 0), MessageSource(TOPIC, 0, 1)]
    assert consumer.committed == [{TP: 1}, {TP: 2}]


async def test_rejected_commit_after_rebalance_does_not_crash_the_loop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    consumer = FakeConsumer([_record(0), _record(1)], reject_first_commits=1)

    await consume_forever(consumer, RecordingHandler())  # type: ignore[arg-type]

    # First commit rejected (message 0 will be redelivered); loop carried on.
    assert consumer.committed == [{TP: 2}]
    assert "commit rejected after group rebalance" in caplog.text


# ------------------------------------------------------------ dead-letter + commit


async def test_poison_message_is_dead_lettered_committed_and_the_next_one_processed(
    json_logs: list[dict[str, Any]],
) -> None:
    dlq, db = InMemoryDeadLetterQueue(), FakeDatabase()
    consumer = FakeConsumer([_record(0, b"\x00 garbage"), _record(1)])

    await consume_forever(consumer, _handler(dlq, db))  # type: ignore[arg-type]

    assert [letter.source.offset for letter in dlq.letters] == [0]
    assert consumer.committed == [{TP: 1}, {TP: 2}]  # poison committed AFTER the DLQ has it
    assert list(db.orders) == ["ord_evt_1"]  # ...and the worker carried on
    # Exactly one outcome line per message, with the correlation fields attached.
    outcomes = [line for line in json_logs if "outcome" in line]
    assert [(o["outcome"], o["offset"]) for o in outcomes] == [
        ("dead_lettered", 0),
        ("processed", 1),
    ]
    dead, processed = outcomes
    assert dead["level"] == "WARNING"
    assert dead["error_type"] == "EventDecodeError"
    assert "event_id" not in dead  # undecodable: no id to correlate by
    assert processed["event_id"] == "evt_1"
    assert processed["attempt"] == 1
    assert processed["partition"] == 0
    assert processed["topic"] == TOPIC
    assert isinstance(processed["duration_ms"], float)


async def test_offset_not_committed_when_the_dlq_publish_fails() -> None:
    dlq = InMemoryDeadLetterQueue()
    dlq.fail_next(DeadLetterPublishError("broker down (simulated)"), times=10)
    consumer = FakeConsumer([_record(0, b"poison"), _record(1)])

    with pytest.raises(RetriesExhaustedError):
        await consume_forever(consumer, _handler(dlq))  # type: ignore[arg-type]

    # Nothing committed — not the poison message, and NOT the next one either
    # (committing offset 2 would implicitly commit offset 0 as well).
    assert consumer.committed == []
    assert dlq.letters == []


async def test_offset_not_committed_when_retries_are_exhausted() -> None:
    db = FakeDatabase()
    db.fail_next_commits = [PersistenceUnavailableError("postgres down (simulated)")] * 10
    dlq = InMemoryDeadLetterQueue()
    consumer = FakeConsumer([_record(0), _record(1)])

    with pytest.raises(RetriesExhaustedError):
        await consume_forever(consumer, _handler(dlq, db))  # type: ignore[arg-type]

    assert consumer.committed == []
    assert dlq.letters == []  # an outage does not dead-letter healthy events
