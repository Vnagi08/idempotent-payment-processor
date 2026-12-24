"""KafkaQueue: EventQueue adapter backed by an aiokafka producer."""

from __future__ import annotations

import asyncio
import logging

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from application.observability import annotate
from application.ports import EventPublishError
from domain.entities import PaymentEvent
from infrastructure.config import KafkaSettings
from infrastructure.messaging.codec import encode_event

logger = logging.getLogger("payment_events.kafka")


class KafkaQueue:
    """Publishes PaymentEvents to a Kafka topic, keyed by event_id.

    Lifecycle: `await start()` once at startup, `await stop()` at shutdown.
    The producer is created in start(): aiokafka binds it to the running event loop,
    so it must not be built at import/factory time (there may be no loop yet, or a
    different one than the app's - e.g. under TestClient).
    """

    def __init__(self, settings: KafkaSettings) -> None:
        self._settings = settings
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._settings.bootstrap_servers,
            # Wait until all in-sync replicas have the message before acknowledging:
            # once publish() returns, the event survives a broker failure.
            acks="all",
            # Broker de-duplicates the producer's own internal retries, so a network
            # blip during send doesn't write the same message twice.
            enable_idempotence=True,
        )
        await self._producer.start()
        logger.info("kafka producer started bootstrap=%s", self._settings.bootstrap_servers)

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None
        logger.info("kafka producer stopped")

    async def publish(self, event: PaymentEvent) -> None:
        if self._producer is None:
            raise EventPublishError("kafka producer not started")
        try:
            async with asyncio.timeout(self._settings.publish_timeout_seconds):
                metadata = await self._producer.send_and_wait(
                    self._settings.topic,
                    key=event.event_id.encode("utf-8"),
                    value=encode_event(event),
                )
        except (KafkaError, TimeoutError) as exc:
            raise EventPublishError(f"failed to publish {event.event_id}: {exc!r}") from exc

        annotate(kafka_partition=metadata.partition, kafka_offset=metadata.offset)
        logger.debug(
            "event published event_id=%s topic=%s partition=%s offset=%s",
            event.event_id,
            metadata.topic,
            metadata.partition,
            metadata.offset,
        )
