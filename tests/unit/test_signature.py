from __future__ import annotations

import hashlib
import hmac

import pytest

from interfaces.api.signature import compute_signature, verify_signature

BODY = b'{"event_id":"evt_1"}'


def test_compute_signature_format_matches_reference(secret: bytes) -> None:
    expected_hex = hmac.new(secret, BODY, hashlib.sha256).hexdigest()
    assert compute_signature(secret, BODY) == f"sha256={expected_hex}"


def test_valid_signature_passes(secret: bytes) -> None:
    assert verify_signature(secret, BODY, compute_signature(secret, BODY))


def test_surrounding_whitespace_in_header_is_tolerated(secret: bytes) -> None:
    assert verify_signature(secret, BODY, f"  {compute_signature(secret, BODY)} ")


def test_tampered_body_fails(secret: bytes) -> None:
    sig = compute_signature(secret, BODY)
    assert not verify_signature(secret, b'{"event_id":"evt_2"}', sig)


def test_wrong_secret_fails(secret: bytes) -> None:
    sig = compute_signature(b"some-other-secret-value", BODY)
    assert not verify_signature(secret, BODY, sig)


@pytest.mark.parametrize(
    "header",
    [None, "", "sha256=", "deadbeef", "sha256=deadbeef", "md5=abc", "sha256=ÿÿ"],
)
def test_missing_or_malformed_header_fails(secret: bytes, header: str | None) -> None:
    assert not verify_signature(secret, BODY, header)


def test_signature_without_prefix_fails(secret: bytes) -> None:
    bare_hex = compute_signature(secret, BODY).removeprefix("sha256=")
    assert not verify_signature(secret, BODY, bare_hex)
