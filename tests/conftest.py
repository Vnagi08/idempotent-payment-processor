from __future__ import annotations

import json
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from fakes import InMemoryEventQueue
from infrastructure.config import ApiSettings, KafkaSettings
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
    return TestClient(create_app(settings, queue=queue))
