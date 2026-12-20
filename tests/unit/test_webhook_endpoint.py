from __future__ import annotations

from fastapi.testclient import TestClient

from fakes import InMemoryEventQueue
from interfaces.api.signature import SIGNATURE_HEADER, compute_signature

URL = "/webhooks/payments"


def _post(client: TestClient, body: bytes, signature: str | None) -> int:
    headers = {"Content-Type": "application/json"}
    if signature is not None:
        headers[SIGNATURE_HEADER] = signature
    return client.post(URL, content=body, headers=headers).status_code


def test_health(client: TestClient) -> None:
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_valid_webhook_returns_202(client: TestClient, secret: bytes, valid_body: bytes) -> None:
    resp = client.post(
        URL,
        content=valid_body,
        headers={SIGNATURE_HEADER: compute_signature(secret, valid_body)},
    )
    assert resp.status_code == 202
    assert resp.json() == {"status": "accepted", "event_id": "evt_123"}


def test_missing_signature_returns_401(client: TestClient, valid_body: bytes) -> None:
    assert _post(client, valid_body, None) == 401


def test_wrong_signature_returns_401(client: TestClient, valid_body: bytes) -> None:
    bad = compute_signature(b"attacker-guessed-secret", valid_body)
    assert _post(client, valid_body, bad) == 401


def test_signature_checked_before_parsing(client: TestClient) -> None:
    # Unauthenticated garbage gets 401, not 422: we never parse it.
    assert _post(client, b"{not json", "sha256=00") == 401


def test_signed_but_invalid_payload_returns_422(client: TestClient, secret: bytes) -> None:
    body = b'{"event_id": "evt_1", "type": "payment.succeeded"}'
    assert _post(client, body, compute_signature(secret, body)) == 422


def test_signed_but_malformed_json_returns_422(client: TestClient, secret: bytes) -> None:
    body = b"{not json"
    assert _post(client, body, compute_signature(secret, body)) == 422


def test_accepted_webhook_is_enqueued(
    client: TestClient, queue: InMemoryEventQueue, secret: bytes, valid_body: bytes
) -> None:
    resp = client.post(
        URL, content=valid_body, headers={SIGNATURE_HEADER: compute_signature(secret, valid_body)}
    )
    assert resp.status_code == 202
    assert [e.event_id for e in queue.published] == ["evt_123"]


def test_queue_unavailable_returns_503_with_retry_after(
    client: TestClient, queue: InMemoryEventQueue, secret: bytes, valid_body: bytes
) -> None:
    queue.make_unavailable()
    resp = client.post(
        URL, content=valid_body, headers={SIGNATURE_HEADER: compute_signature(secret, valid_body)}
    )
    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "5"
    assert queue.published == []


def test_rejected_webhooks_are_not_enqueued(
    client: TestClient, queue: InMemoryEventQueue, secret: bytes, valid_body: bytes
) -> None:
    assert _post(client, valid_body, "sha256=00") == 401
    bad = b'{"event_id": "evt_1"}'
    assert _post(client, bad, compute_signature(secret, bad)) == 422
    assert queue.published == []
