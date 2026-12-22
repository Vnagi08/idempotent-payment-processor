"""Consume payment events from Kafka with manual offset commits."""

from __future__ import annotations

import asyncio
import logging

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.errors import CommitFailedError

from infrastructure.config import KafkaSettings
from infrastructure.messaging.codec import EventDecodeError, decode_event

logger = logging.getLogger("payment_events.worker")


def handle_message(value: bytes, partition: int, offset: int) -> None:
    """Process one message. Day 2: decode and log only — no side effects yet.

    Note: there is NO duplicate check here. The same event_id delivered twice is
    handled twice. That is the problem the next phases solve.
    """
    try:
        event = decode_event(value)
    except EventDecodeError:
        # Poison message: retrying can never succeed. For now, log and move on
        # (a dead-letter queue comes in a later phase).
        logger.exception("skipping undecodable message partition=%s offset=%s", partition, offset)
        return

    logger.info(
        "event handled event_id=%s type=%s order_ref=%s amount=%s partition=%s offset=%s",
        event.event_id,
        event.type,
        event.order_ref,
        event.amount,
        partition,
        offset,
    )


def build_consumer(settings: KafkaSettings) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        settings.topic,
        bootstrap_servers=settings.bootstrap_servers,
        group_id=settings.consumer_group,
        # We decide when a message counts as "done", not a background timer.
        enable_auto_commit=False,
        # A brand-new group with no committed offset starts at the beginning of the topic,
        # so events published before the first worker started are not skipped.
        auto_offset_reset="earliest",
    )


async def consume_forever(consumer: AIOKafkaConsumer) -> None:
    """Handle each message, then commit its offset. Runs until cancelled."""
    async for record in consumer:
        handle_message(record.value, record.partition, record.offset)
        # Commit AFTER handling. The committed offset is the NEXT offset to read,
        # hence +1. A crash before this line means the message is redelivered
        # (at-least-once), never lost.
        try:
            await consumer.commit(
                {TopicPartition(record.topic, record.partition): record.offset + 1}
            )
        except CommitFailedError:
            # The group rebalanced (e.g. broker restart, slow handling) and this
            # partition may now belong to another member. Our commit is rejected, so
            # the message will be redelivered from the last committed offset — a
            # duplicate, by design. Keep consuming; the consumer rejoins the group.
            logger.warning(
                "commit rejected after group rebalance partition=%s offset=%s; "
                "message will be redelivered",
                record.partition,
                record.offset,
            )


async def run_worker(settings: KafkaSettings, stop: asyncio.Event) -> None:
    consumer = build_consumer(settings)
    await consumer.start()
    logger.info(
        "worker started topic=%s group=%s bootstrap=%s",
        settings.topic,
        settings.consumer_group,
        settings.bootstrap_servers,
    )
    consume_task = asyncio.create_task(consume_forever(consumer))
    stop_task = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait({consume_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        if consume_task in done:
            consume_task.result()  # re-raise a crash in the consume loop
    finally:
        for task in (consume_task, stop_task):
            task.cancel()
        await asyncio.gather(consume_task, stop_task, return_exceptions=True)
        # Leaves the group cleanly so partitions are reassigned without waiting for a timeout.
        await consumer.stop()
        logger.info("worker stopped")
