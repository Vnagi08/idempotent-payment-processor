"""Log context (contextvars), JSON/text formatting, and one line per API request."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from typing import Any

import pytest
from fastapi.testclient import TestClient

from application.observability import annotate, current_log_fields, log_context
from infrastructure.logging_config import JsonFormatter, TextFormatter
from interfaces.api.signature import SIGNATURE_HEADER, compute_signature

log = logging.getLogger("test.structured")


# ------------------------------------------------------------------ log context


def test_context_nests_and_restores() -> None:
    assert current_log_fields() == {}
    with log_context(partition=1, offset=7):
        with log_context(event_id="evt_1"):
            assert current_log_fields() == {"partition": 1, "offset": 7, "event_id": "evt_1"}
        assert current_log_fields() == {"partition": 1, "offset": 7}
    assert current_log_fields() == {}


def test_annotate_adds_to_the_innermost_context_and_is_noop_outside() -> None:
    annotate(ignored=True)  # no context open: nothing happens
    with log_context(offset=7):
        annotate(event_id="evt_1", attempt=2)
        assert current_log_fields() == {"offset": 7, "event_id": "evt_1", "attempt": 2}
    assert current_log_fields() == {}


async def test_concurrent_tasks_never_see_each_others_fields() -> None:
    seen: dict[str, dict[str, object]] = {}

    async def handle(event_id: str) -> None:
        with log_context(event_id=event_id):
            await asyncio.sleep(0)  # let the other task run in between
            annotate(step="after-await")
            await asyncio.sleep(0)
            seen[event_id] = current_log_fields()

    await asyncio.gather(handle("evt_a"), handle("evt_b"))

    assert seen == {
        "evt_a": {"event_id": "evt_a", "step": "after-await"},
        "evt_b": {"event_id": "evt_b", "step": "after-await"},
    }


# ------------------------------------------------------------------ formatters


def _record(message: str, **extra: Any) -> logging.LogRecord:
    return log.makeRecord(log.name, logging.INFO, __file__, 1, message, (), None, extra=extra)


def test_json_line_has_base_fields_context_and_extra() -> None:
    with log_context(partition=0, offset=41, outcome="placeholder"):
        line = json.loads(JsonFormatter().format(_record("event processed", outcome="processed")))

    assert line["level"] == "INFO"
    assert line["logger"] == "test.structured"
    assert line["message"] == "event processed"
    assert line["partition"] == 0
    assert line["offset"] == 41
    assert line["outcome"] == "processed"  # extra= wins over the context
    assert line["ts"].endswith("+00:00")


def test_json_line_includes_exceptions() -> None:
    try:
        raise ValueError("boom")
    except ValueError:
        record = log.makeRecord(log.name, logging.ERROR, __file__, 1, "failed", (), sys.exc_info())
    line = json.loads(JsonFormatter().format(record))

    assert "ValueError: boom" in line["exc"]


def test_text_format_appends_fields_as_key_value() -> None:
    with log_context(offset=3):
        text = TextFormatter().format(_record("duplicate skipped", duplicate_layer="db"))

    assert text.endswith("duplicate skipped offset=3 duplicate_layer=db")


# ------------------------------------------------------------------ API: one line per request


def _request_lines(json_logs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [line for line in json_logs if line["message"] == "request handled"]


def test_api_writes_one_line_per_request_with_correlation_id(
    client: TestClient, secret: bytes, valid_body: bytes, json_logs: list[dict[str, Any]]
) -> None:
    response = client.post(
        "/webhooks/payments",
        content=valid_body,
        headers={SIGNATURE_HEADER: compute_signature(secret, valid_body), "X-Request-ID": "req-42"},
    )

    assert response.headers["X-Request-ID"] == "req-42"  # echoed back
    [line] = _request_lines(json_logs)
    assert line["request_id"] == "req-42"
    assert line["event_id"] == "evt_123"
    assert line["outcome"] == "accepted"
    assert line["status"] == 202
    assert line["method"] == "POST"
    assert line["path"] == "/webhooks/payments"
    assert line["level"] == "INFO"


@pytest.mark.parametrize(
    ("body", "sign", "status", "outcome"),
    [
        (b'{"event_id": "evt_1"}', False, 401, "invalid_signature"),
        (b'{"event_id": "evt_1"}', True, 422, "invalid_payload"),
    ],
)
def test_rejections_are_logged_once_as_warnings(
    client: TestClient,
    secret: bytes,
    json_logs: list[dict[str, Any]],
    body: bytes,
    sign: bool,
    status: int,
    outcome: str,
) -> None:
    headers = {SIGNATURE_HEADER: compute_signature(secret, body) if sign else "sha256=00"}
    response = client.post("/webhooks/payments", content=body, headers=headers)

    assert response.status_code == status
    [line] = _request_lines(json_logs)
    assert line["outcome"] == outcome
    assert line["level"] == "WARNING"
    assert len(line["request_id"]) == 32  # generated when the caller sent none


def test_health_checks_are_quiet(client: TestClient, json_logs: list[dict[str, Any]]) -> None:
    client.get("/health")

    [line] = _request_lines(json_logs)
    assert line["level"] == "DEBUG"
