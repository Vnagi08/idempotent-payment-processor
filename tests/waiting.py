"""Wait for a real condition instead of sleeping a guessed amount of time.

A fixed sleep encodes an assumption about how fast the machine is ("1.2 s is enough
for a 1 s TTL", "Postgres answers right after unpause"). On a busy CI runner that
assumption breaks and the test flakes. Polling a condition with a generous deadline
is as fast as the machine allows and only fails if the condition never holds.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable


async def wait_until(
    condition: Callable[[], Awaitable[bool]],
    *,
    timeout: float,
    what: str,
    interval: float = 0.05,
) -> float:
    """Poll `condition` until it returns True; return the seconds it took.

    Raises AssertionError naming `what` if it is still False after `timeout` seconds.
    """
    started = time.monotonic()
    deadline = started + timeout
    while not await condition():
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out after {timeout:.0f}s waiting for {what}")
        await asyncio.sleep(interval)
    return time.monotonic() - started
