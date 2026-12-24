"""Retry with exponential backoff and full jitter.

For the n-th retry (n = 1, 2, ...):

    ceiling(n) = min(max_delay, base_delay * 2 ** (n - 1))     0.5, 1, 2, 4, 8, 15, 15 ...
    delay(n)   = uniform random in [0, ceiling(n))             "full jitter"

Exponential: each failure doubles how long we leave the struggling dependency alone.
Full jitter: workers that failed at the same moment (the database went down for
all of them) retry at *different* moments instead of all together — no synchronised
"retry storm" hammering the database the instant it comes back.

Only TransientError is retried. A PermanentError, or any unclassified exception,
is re-raised immediately: retrying cannot change its outcome.

Pure apart from the injected `sleep` and `random`, so tests run without waiting.
"""

from __future__ import annotations

import asyncio
import logging
import random as _random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from application.errors import RetriesExhaustedError, TransientError
from application.observability import Metrics, NullMetrics

logger = logging.getLogger("payment_events.retry")

Sleep = Callable[[float], Awaitable[None]]
Random = Callable[[], float]  # returns a float in [0.0, 1.0)


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int  # total attempts, including the first one
    base_delay: float  # ceiling of the first retry's delay, seconds
    max_delay: float  # cap on any single delay, seconds

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if not 0 < self.base_delay <= self.max_delay:
            raise ValueError("need 0 < base_delay <= max_delay")

    def ceiling(self, retry: int) -> float:
        """Upper bound of the delay before the `retry`-th retry (1-based)."""
        if retry < 1:
            raise ValueError("retry numbers start at 1")
        # min() before the power would overflow for large retry numbers.
        exponent = min(retry - 1, 64)
        return min(self.max_delay, self.base_delay * 2.0**exponent)

    def delay(self, retry: int, rand: float) -> float:
        """Full jitter: `rand` in [0, 1) scales the ceiling."""
        if not 0.0 <= rand < 1.0:
            raise ValueError("rand must be in [0, 1)")
        return rand * self.ceiling(retry)

    def worst_case_total_delay(self) -> float:
        """Longest possible total sleep before giving up (every jitter maximal)."""
        return sum(self.ceiling(n) for n in range(1, self.max_attempts))


class Retrier:
    def __init__(
        self,
        policy: RetryPolicy,
        sleep: Sleep = asyncio.sleep,
        random: Random = _random.random,  # jitter, not security: S311 doesn't apply
        metrics: Metrics | None = None,
    ) -> None:
        self._policy = policy
        self._sleep = sleep
        self._random = random
        self._metrics: Metrics = metrics or NullMetrics()

    @property
    def policy(self) -> RetryPolicy:
        return self._policy

    async def run[T](
        self, operation: Callable[[int], Awaitable[T]], *, what: str, kind: str = "process"
    ) -> T:
        """Call `operation(attempt)` until it succeeds, retrying TransientError only.

        `what` names the work in log lines (e.g. "event_id=evt_1"); `kind` labels the
        retries_total metric ("process", "dead_letter").
        Raises RetriesExhaustedError once `max_attempts` attempts have failed.
        """
        max_attempts = self._policy.max_attempts
        attempt = 1
        while True:
            try:
                return await operation(attempt)
            except TransientError as exc:
                if attempt >= max_attempts:
                    logger.error(
                        "giving up %s after %d/%d attempts: %r", what, attempt, max_attempts, exc
                    )
                    raise RetriesExhaustedError(attempt, exc) from exc
                delay = self._policy.delay(attempt, self._random())
                self._metrics.retried(kind)
                logger.warning(
                    "transient failure %s attempt=%d/%d, retrying in %.2fs: %r",
                    what,
                    attempt,
                    max_attempts,
                    delay,
                    exc,
                    extra={
                        "attempt": attempt,
                        "max_attempts": max_attempts,
                        "retry_in_s": round(delay, 3),
                        "error": repr(exc),
                    },
                )
                await self._sleep(delay)
                attempt += 1
