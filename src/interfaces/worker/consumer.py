"""Consume payment events from Kafka with manual offset commits."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.errors import CommitFailedError

from application.errors import PermanentError
from application.use_cases.process_payment_event import ProcessingOutcome, ProcessPaymentEvent
from infrastructure.config import KafkaSettings, WorkerSettings
from infrastructure.db.session import create_engine, create_session_factory
from infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from infrastructure.idempotency.redis_store import RedisIdempotencyStore
from infrastructure.messaging.codec import EventDecodeError, decode_event

logger = logging.getLogger("payment_events.worker")

# (value, partition, offset) -> handled. Returning means "safe to commit".
MessageHandler = Callable[[bytes, int, int], Awaitable[None]]
Sleep = Callable[[float], Awaitable[None]]


class PaymentEventMessageHandler:
    """Decode a message and run ProcessPaymentEvent until the outcome is final.

    PROCESSED / DUPLICATE / DEAD -> return (the offset may be committed).
    IN_PROGRESS           -> another worker holds the lease. Committing now could
                             lose the event if that worker has crashed, so wait and
                             try again: either it finishes (-> DUPLICATE) or its
                             lease expires and we acquire it (-> PROCESSED).
    """

    def __init__(
        self,
        process: ProcessPaymentEvent,
        lease_poll_seconds: float,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        self._process = process
        self._poll = lease_poll_seconds
        self._sleep = sleep

    async def __call__(self, value: bytes, partition: int, offset: int) -> None:
        try:
            event = decode_event(value)
        except EventDecodeError:
            # Poison message: retrying can never succeed. For now, log and move on
            # (a dead-letter queue comes in a later phase).
            logger.exception(
                "skipping undecodable message partition=%s offset=%s", partition, offset
            )
            return

        waited = False
        while True:
            try:
                outcome = await self._process.execute(event)
            except PermanentError as exc:
                # Retrying won't help and nothing was written. (Dead-lettered next.)
                logger.warning(
                    "event rejected event_id=%s partition=%s offset=%s: %s",
                    event.event_id,
                    partition,
                    offset,
                    exc,
                )
                return
            if outcome is ProcessingOutcome.PROCESSED:
                logger.info(
                    "event processed event_id=%s partition=%s offset=%s",
                    event.event_id,
                    partition,
                    offset,
                )
                return
            if outcome is ProcessingOutcome.DUPLICATE:
                logger.info(
                    "duplicate skipped event_id=%s partition=%s offset=%s",
                    event.event_id,
                    partition,
                    offset,
                )
                return
            if outcome is ProcessingOutcome.DEAD:
                logger.info(
                    "already dead-lettered, skipped event_id=%s partition=%s offset=%s",
                    event.event_id,
                    partition,
                    offset,
                )
                return
            # IN_PROGRESS: log once at INFO, then quietly poll.
            logger.log(
                logging.DEBUG if waited else logging.INFO,
                "lease held elsewhere, waiting event_id=%s partition=%s offset=%s",
                event.event_id,
                partition,
                offset,
            )
            waited = True
            await self._sleep(self._poll)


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


async def consume_forever(consumer: AIOKafkaConsumer, handle: MessageHandler) -> None:
    """Handle each message, then commit its offset. Runs until cancelled."""
    async for record in consumer:
        await handle(record.value, record.partition, record.offset)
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


async def run_worker(settings: WorkerSettings, stop: asyncio.Event) -> None:
    store = RedisIdempotencyStore.from_settings(settings.redis, settings.idempotency)
    engine = create_engine(settings.database)
    session_factory = create_session_factory(engine)

    def uow_factory() -> SqlAlchemyUnitOfWork:
        return SqlAlchemyUnitOfWork(session_factory)

    handler = PaymentEventMessageHandler(
        ProcessPaymentEvent(store, uow_factory), settings.idempotency.lease_poll_seconds
    )
    consumer = build_consumer(settings.kafka)
    await consumer.start()
    logger.info(
        "worker started topic=%s group=%s bootstrap=%s lease_ttl=%ss done_ttl=%ss",
        settings.kafka.topic,
        settings.kafka.consumer_group,
        settings.kafka.bootstrap_servers,
        settings.idempotency.lease_ttl_seconds,
        settings.idempotency.done_ttl_seconds,
    )
    consume_task = asyncio.create_task(consume_forever(consumer, handler))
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
        await store.close()
        await engine.dispose()
        logger.info("worker stopped")
