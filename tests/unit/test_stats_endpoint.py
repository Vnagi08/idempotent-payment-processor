"""GET /stats with fake count sources."""

from __future__ import annotations

from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from pydantic import SecretStr

from application.ports import StatsUnavailableError, TableCounts
from application.use_cases.get_stats import GetStats
from fakes import InMemoryEventQueue
from infrastructure.config import ApiSettings, KafkaSettings
from interfaces.api.app import create_app


class FixedTables:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error

    async def counts(self) -> TableCounts:
        if self.error:
            raise self.error
        return TableCounts(orders=7, refunds=2, processed_events=9)


class FixedDeadLetters:
    async def total(self) -> int:
        return 3


def _client(stats: GetStats | None) -> TestClient:
    settings = ApiSettings(
        webhook_secret=SecretStr("test-secret-at-least-16-chars"),
        kafka=KafkaSettings(_env_file=None),
        _env_file=None,
    )
    app = create_app(
        settings, queue=InMemoryEventQueue(), registry=CollectorRegistry(), stats=stats
    )
    return TestClient(app)


def test_stats_reports_table_counts_and_dlq_total() -> None:
    resp = _client(GetStats(FixedTables(), FixedDeadLetters())).get("/stats")

    assert resp.status_code == 200
    assert resp.json() == {"orders": 7, "refunds": 2, "processed_events": 9, "dead_letters": 3}


def test_stats_source_down_is_503_with_retry_after() -> None:
    down = FixedTables(StatsUnavailableError("database: connection refused"))

    resp = _client(GetStats(down, FixedDeadLetters())).get("/stats")

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "5"


def test_stats_not_configured_is_503() -> None:
    assert _client(None).get("/stats").status_code == 503
