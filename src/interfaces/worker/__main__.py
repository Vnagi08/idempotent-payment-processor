"""Worker entrypoint:  python -m interfaces.worker"""

from __future__ import annotations

import asyncio
import contextlib
import signal

from prometheus_client import start_http_server

from infrastructure.config import WorkerSettings
from infrastructure.logging_config import configure_logging
from infrastructure.metrics import metrics_for
from interfaces.worker.consumer import run_supervised


async def main() -> None:
    settings = WorkerSettings()
    configure_logging(settings.log_level, settings.log_format)
    # Prometheus scrapes GET :<metrics_port>/metrics (a small HTTP server thread).
    start_http_server(settings.metrics_port)
    metrics = metrics_for()

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        # Not supported on Windows event loops; there Ctrl+C raises KeyboardInterrupt instead.
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    await run_supervised(settings, stop, metrics)


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
