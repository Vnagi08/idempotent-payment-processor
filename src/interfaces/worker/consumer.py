"""Consume payment events from Kafka with manual offset commits."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.errors import CommitFailedError

from application.observability import Metrics, NullMetrics, log_context
from application.ports import MessageSource
from application.retry import Retrier
from application.use_cases.handle_event_message import HandleEventMessage, MessageOutcome
from application.use_cases.process_payment_event import ProcessPaymentEvent
from infrastructure.config import KafkaSettings, WorkerSettings
from infrastructure.db.session import create_engine, create_session_factory
from infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from infrastructure.idempotency.redis_delivery_counter import RedisDeliveryCounter
from infrastructure.idempotency.redis_store import RedisIdempotencyStore, connect_redis
from infrastructure.messaging.codec import decode_event
from infrastructure.messaging.kafka_dead_letter import KafkaDeadLetterQueue

logger = logging.getLogger("payment_events.worker")

# (value, source) -> handled. Returning means "safe to commit"; raising means "don't".
MessageHandler = Callable[[bytes, MessageSource], Awaitable[None]]


class PaymentEventMessageHandler:
    """Adapts HandleEventMessage to the consume loop and logs each final outcome.

    Retries, dead-lettering and the IN_PROGRESS wait all happen inside
    HandleEventMessage; any exception it raises propagates (no commit).
    """

    def __init__(self, handle: HandleEventMessage) -> None:
        self._handle = handle

    async def __call__(self, value: bytes, source: MessageSource) -> None:
        # Everything logged while handling this message carries these fields, plus
        # whatever inner layers annotate (event_id, attempt, duplicate_layer, ...).
        with log_context(topic=source.topic, partition=source.partition, offset=source.offset):
            try:
                outcome = await self._handle(value, source)
            except Exception as exc:
                logger.error(
                    "event handling failed, offset not committed",
                    extra={"outcome": "failed", "error": repr(exc)},
                )
                raise
            # THE one line per outcome.
            level = logging.WARNING if outcome is MessageOutcome.DEAD_LETTERED else logging.INFO
            logger.log(level, _OUTCOME_MESSAGES[outcome], extra={"outcome": outcome.value})


_OUTCOME_MESSAGES = {
    MessageOutcome.PROCESSED: "event processed",
    MessageOutcome.DUPLICATE: "duplicate skipped",
    MessageOutcome.ALREADY_DEAD: "already dead-lettered, skipped",
    MessageOutcome.DEAD_LETTERED: "moved to dead-letter queue",
}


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
        await handle(record.value, MessageSource(record.topic, record.partition, record.offset))
        # Commit AFTER handling (processed, or durably dead-lettered). The committed
        # offset is the NEXT offset to read, hence +1. If handling raised, we never
        # get here — and we must not carry on to later messages either: committing a
        # later offset would implicitly commit this one too. So the exception ends
        # the loop, the worker restarts, and the message is redelivered.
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


async def run_worker(
    settings: WorkerSettings, stop: asyncio.Event, metrics: Metrics | None = None
) -> None:
    metrics = metrics or NullMetrics()
    redis = connect_redis(settings.redis)
    store = RedisIdempotencyStore(
        redis, settings.idempotency.lease_ttl_seconds, settings.idempotency.done_ttl_seconds
    )
    deliveries = RedisDeliveryCounter(redis, settings.idempotency.delivery_count_ttl_seconds)
    engine = create_engine(settings.database)
    session_factory = create_session_factory(engine)
    dead_letters = KafkaDeadLetterQueue(settings.kafka)

    def uow_factory() -> SqlAlchemyUnitOfWork:
        return SqlAlchemyUnitOfWork(session_factory)

    handler = PaymentEventMessageHandler(
        HandleEventMessage(
            decode=decode_event,
            process=ProcessPaymentEvent(store, uow_factory, metrics=metrics),
            dead_letters=dead_letters,
            store=store,
            retrier=Retrier(settings.retry.policy(), metrics=metrics),
            lease_poll_seconds=settings.idempotency.lease_poll_seconds,
            metrics=metrics,
            deliveries=deliveries,
            max_deliveries=settings.max_deliveries,
        )
    )
    consumer = build_consumer(settings.kafka)
    await dead_letters.start()
    await consumer.start()
    policy = settings.retry.policy()
    logger.info(
        "worker started topic=%s dlq=%s group=%s bootstrap=%s lease_ttl=%ss "
        "retry=%d attempts, backoff %.1fs..%.1fs (full jitter) max_deliveries=%d",
        settings.kafka.topic,
        settings.kafka.dlq_topic,
        settings.kafka.consumer_group,
        settings.kafka.bootstrap_servers,
        settings.idempotency.lease_ttl_seconds,
        policy.max_attempts,
        policy.base_delay,
        policy.max_delay,
        settings.max_deliveries,
    )
    consume_task = asyncio.create_task(consume_forever(consumer, handler))
    stop_task = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait({consume_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        if consume_task in done and (error := consume_task.exception()) is not None:
            logger.critical(
                "worker stopping without committing the current message "
                "(it will be redelivered after restart): %r",
                error,
            )
            raise error
    finally:
        for task in (consume_task, stop_task):
            task.cancel()
        await asyncio.gather(consume_task, stop_task, return_exceptions=True)
        # Leaves the group cleanly so partitions are reassigned without waiting for a timeout.
        await consumer.stop()
        await dead_letters.stop()
        await redis.aclose()
        await engine.dispose()
        logger.info("worker stopped")


# A run that lasted this long was healthy: the next crash starts the backoff afresh.
_HEALTHY_RUN_SECONDS = 60.0


async def run_supervised(
    settings: WorkerSettings,
    stop: asyncio.Event,
    metrics: Metrics | None = None,
    *,
    restart_base_delay: float = 0.5,
    restart_max_delay: float = 30.0,
) -> None:
    """Run the worker; when it crashes, restart it in process (with backoff).

    A crash = an exception escaped run_worker: the current message was NOT committed,
    so the restarted consumer rejoins the group and gets it again. That redelivery
    is what the crash-loop guard counts. Docker's `restart: unless-stopped` is still
    there for deaths no Python code survives (OOM kill, segfault).

    Exits when `stop` is set. Not caught: BaseException (cancellation, Ctrl+C).
    """
    metrics = metrics or NullMetrics()
    crashes_in_a_row = 0
    while not stop.is_set():
        started = time.monotonic()
        try:
            await run_worker(settings, stop, metrics)
            return  # stopped on request
        except Exception as exc:
            metrics.worker_crashed()
            if time.monotonic() - started > _HEALTHY_RUN_SECONDS:
                crashes_in_a_row = 0
            crashes_in_a_row += 1
            delay = min(restart_max_delay, restart_base_delay * 2 ** (crashes_in_a_row - 1))
            logger.error(
                "worker crashed, restarting",
                extra={
                    "error": repr(exc),
                    "crashes_in_a_row": crashes_in_a_row,
                    "restart_in_s": delay,
                },
            )
        # Sleep, but wake up at once on shutdown.
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=delay)
