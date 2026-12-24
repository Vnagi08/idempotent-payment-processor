"""KafkaDeadLetterCount: the DeadLetterCount port. Messages in the DLQ topic.

    total = sum over partitions of (end offset - beginning offset)

Offsets, not a scan: no message is read. Exact for our DLQ, which is never compacted
or transactional, and only shrinks when retention deletes old segments (then the
beginning offset moves up and the count drops: "currently held", not "ever").
"""

from __future__ import annotations

import asyncio

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError

from application.ports import StatsUnavailableError
from infrastructure.config import KafkaSettings

TIMEOUT_SECONDS = 5.0


class KafkaDeadLetterCount:
    """Lifecycle: `await start()` once, `await stop()` at shutdown (clients are reused)."""

    def __init__(self, settings: KafkaSettings) -> None:
        self._bootstrap = settings.bootstrap_servers
        self._topic = settings.dlq_topic
        # Created in start(), inside the running loop (aiokafka binds clients to it).
        self._admin: AIOKafkaAdminClient | None = None
        self._consumer: AIOKafkaConsumer | None = None

    async def start(self) -> None:
        self._admin = AIOKafkaAdminClient(bootstrap_servers=self._bootstrap)
        # No group_id: only asks for offsets, never joins a group or commits.
        self._consumer = AIOKafkaConsumer(
            bootstrap_servers=self._bootstrap, enable_auto_commit=False
        )
        await self._admin.start()
        await self._consumer.start()

    async def stop(self) -> None:
        if self._consumer is not None:
            await self._consumer.stop()
        if self._admin is not None:
            await self._admin.close()
        self._admin = self._consumer = None

    async def total(self) -> int:
        if self._admin is None or self._consumer is None:
            raise StatsUnavailableError("kafka: dead-letter counter not started")
        try:
            return await asyncio.wait_for(self._total(self._admin, self._consumer), TIMEOUT_SECONDS)
        except (KafkaError, OSError, TimeoutError) as exc:
            raise StatsUnavailableError(f"kafka: {exc!r}") from exc

    async def _total(self, admin: AIOKafkaAdminClient, consumer: AIOKafkaConsumer) -> int:
        # list_topics first: describing a missing topic would AUTO-CREATE it on a
        # broker with auto-creation on (dev setups) — a read must not write.
        if self._topic not in await admin.list_topics():
            return 0
        [description] = await admin.describe_topics([self._topic])
        tps = [TopicPartition(self._topic, p["partition"]) for p in description["partitions"]]
        if not tps:
            return 0
        end = await consumer.end_offsets(tps)
        begin = await consumer.beginning_offsets(tps)
        return sum(end[tp] - begin[tp] for tp in tps)
