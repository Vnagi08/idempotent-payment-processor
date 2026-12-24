"""GetStats: what the system has done, from the stores of record.

Counts come from Postgres (orders, refunds, processed_events) and the DLQ topic,
not from Prometheus counters: counters reset when a process restarts and are per
replica; the tables and the topic are the durable truth. The simulation uses this to
check its numbers.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from application.ports import DeadLetterCount, TableCounter


@dataclass(frozen=True, slots=True)
class SystemStats:
    orders: int
    refunds: int
    processed_events: int
    dead_letters: int


class GetStats:
    def __init__(self, tables: TableCounter, dead_letters: DeadLetterCount) -> None:
        self._tables = tables
        self._dead_letters = dead_letters

    async def execute(self) -> SystemStats:
        # Independent sources: ask both at once. Either failing raises
        # StatsUnavailableError (TransientError) -> the route answers 503.
        counts, dead = await asyncio.gather(self._tables.counts(), self._dead_letters.total())
        return SystemStats(
            orders=counts.orders,
            refunds=counts.refunds,
            processed_events=counts.processed_events,
            dead_letters=dead,
        )
