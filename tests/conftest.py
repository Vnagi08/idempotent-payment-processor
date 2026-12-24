from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from pydantic import SecretStr

from fakes import InMemoryEventQueue
from infrastructure.config import ApiSettings, KafkaSettings
from infrastructure.logging_config import JsonFormatter
from interfaces.api.app import create_app

TEST_SECRET = "test-secret-at-least-16-chars"


@pytest.fixture
def secret() -> bytes:
    return TEST_SECRET.encode()


@pytest.fixture
def valid_payload() -> dict[str, Any]:
    return {
        "event_id": "evt_123",
        "type": "payment.succeeded",
        "amount": 1999,
        "currency": "USD",
        "order_ref": "ord_42",
        "created_at": "2026-12-19T10:00:00Z",
    }


@pytest.fixture
def valid_body(valid_payload: dict[str, Any]) -> bytes:
    return json.dumps(valid_payload).encode()


@pytest.fixture
def queue() -> InMemoryEventQueue:
    return InMemoryEventQueue()


@pytest.fixture
def client(queue: InMemoryEventQueue) -> TestClient:
    # _env_file=None: don't read the developer's .env during tests.
    settings = ApiSettings(
        webhook_secret=SecretStr(TEST_SECRET),
        kafka=KafkaSettings(_env_file=None),
        _env_file=None,
    )
    # A fresh registry per test: counters start at zero and never collide.
    return TestClient(create_app(settings, queue=queue, registry=CollectorRegistry()))


class _JsonCollector(logging.Handler):
    """Formats each record with the production JsonFormatter AT EMIT TIME (while the
    log context is still open) and keeps the parsed dict."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.setFormatter(JsonFormatter())
        self.lines: list[dict[str, Any]] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(json.loads(self.format(record)))


@pytest.fixture
def json_logs() -> Iterator[list[dict[str, Any]]]:
    """Every log line written during the test, as the JSON objects production emits."""
    collector = _JsonCollector()
    root = logging.getLogger()
    previous_level = root.level
    root.addHandler(collector)
    root.setLevel(logging.DEBUG)
    try:
        yield collector.lines
    finally:
        root.removeHandler(collector)
        root.setLevel(previous_level)
