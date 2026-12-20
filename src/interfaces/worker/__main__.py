"""Worker entrypoint:  python -m interfaces.worker"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal

from infrastructure.config import WorkerSettings
from interfaces.worker.consumer import run_worker


async def main() -> None:
    settings = WorkerSettings()
    logging.basicConfig(
        level=settings.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        # Not supported on Windows event loops; there Ctrl+C raises KeyboardInterrupt instead.
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    await run_worker(settings.kafka, stop)


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
