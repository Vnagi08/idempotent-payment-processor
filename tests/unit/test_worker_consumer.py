from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import CommitFailedError

from domain.entities import EventType, PaymentEvent
from domain.money import Money
from infrastructure.messaging.codec import encode_event
from interfaces.worker.consumer import consume_forever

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


def _record(offset: int, partition: int = 0, value: bytes | None = None) -> FakeRecord:
    event = PaymentEvent(
        event_id=f"evt_{offset}",
        type=EventType.PAYMENT_SUCCEEDED,
        amount=Money(100, "USD"),
        order_ref="ord_1",
        created_at=datetime(2026, 12, 22, tzinfo=UTC),
    )
    return FakeRecord(TOPIC, partition, offset, value if value is not None else encode_event(event))


async def test_commits_offset_plus_one_after_each_message() -> None:
    consumer = FakeConsumer([_record(0), _record(1)])

    await consume_forever(consumer)  # type: ignore[arg-type]

    tp = TopicPartition(TOPIC, 0)
    assert consumer.committed == [{tp: 1}, {tp: 2}]


async def test_rejected_commit_after_rebalance_does_not_crash_the_loop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    consumer = FakeConsumer([_record(0), _record(1)], reject_first_commits=1)

    await consume_forever(consumer)  # type: ignore[arg-type]

    # First commit rejected (message 0 will be redelivered); loop carried on.
    assert consumer.committed == [{TopicPartition(TOPIC, 0): 2}]
    assert "commit rejected after group rebalance" in caplog.text


async def test_poison_message_is_skipped_and_committed() -> None:
    consumer = FakeConsumer([_record(0, value=b"not json"), _record(1)])

    await consume_forever(consumer)  # type: ignore[arg-type]

    tp = TopicPartition(TOPIC, 0)
    assert consumer.committed == [{tp: 1}, {tp: 2}]
