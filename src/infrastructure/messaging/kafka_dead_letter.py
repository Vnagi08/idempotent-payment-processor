"""KafkaDeadLetterQueue: DeadLetterQueue adapter publishing to the DLQ topic.

Message layout on `payment-events-dlq`:
    key      event_id (if the payload could be decoded), else none
    value    the ORIGINAL message bytes, unchanged — so it can be replayed as is
    headers  error_type, error_message, attempts, original_topic,
             original_partition, original_offset, failed_at (ISO 8601, UTC), event_id
"""

from __future__ import annotations

import asyncio
import logging

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from application.observability import annotate
from application.ports import DeadLetter, DeadLetterPublishError
from infrastructure.config import KafkaSettings

logger = logging.getLogger("payment_events.dlq")

HEADERS = (
    "error_type",
    "error_message",
    "attempts",
    "original_topic",
    "original_partition",
    "original_offset",
    "failed_at",
    "event_id",
)
MAX_ERROR_MESSAGE_CHARS = 2000  # keep headers small; full detail is in the worker logs


def dead_letter_headers(letter: DeadLetter) -> list[tuple[str, bytes]]:
    values = {
        "error_type": letter.error_type,
        "error_message": letter.error_message[:MAX_ERROR_MESSAGE_CHARS],
        "attempts": str(letter.attempts),
        "original_topic": letter.source.topic,
        "original_partition": str(letter.source.partition),
        "original_offset": str(letter.source.offset),
        "failed_at": letter.failed_at.isoformat(),
        "event_id": letter.event_id or "",
    }
    return [(name, values[name].encode("utf-8")) for name in HEADERS]


class KafkaDeadLetterQueue:
    """Lifecycle: `await start()` once at startup, `await stop()` at shutdown."""

    def __init__(self, settings: KafkaSettings) -> None:
        self._settings = settings
        self._producer = AIOKafkaProducer(
            bootstrap_servers=settings.bootstrap_servers,
            # Same durability as the main topic: once publish() returns, the dead
            # letter survives a broker failure — we are about to commit the offset.
            acks="all",
            enable_idempotence=True,
        )

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        await self._producer.stop()

    async def publish(self, letter: DeadLetter) -> None:
        key = letter.event_id.encode("utf-8") if letter.event_id else None
        try:
            async with asyncio.timeout(self._settings.publish_timeout_seconds):
                metadata = await self._producer.send_and_wait(
                    self._settings.dlq_topic,
                    key=key,
                    value=letter.payload,
                    headers=dead_letter_headers(letter),
                )
        except (KafkaError, TimeoutError) as exc:
            raise DeadLetterPublishError(f"failed to dead-letter {letter.source}: {exc!r}") from exc
        annotate(dlq_partition=metadata.partition, dlq_offset=metadata.offset)
        logger.debug(
            "dead letter published topic=%s partition=%s offset=%s for %s/%s@%s",
            metadata.topic,
            metadata.partition,
            metadata.offset,
            letter.source.topic,
            letter.source.partition,
            letter.source.offset,
        )
