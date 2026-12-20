"""HMAC-SHA256 webhook signature computation and verification.

Header format:  X-Signature: sha256=<lowercase hex of HMAC-SHA256(secret, raw_body)>
"""

from __future__ import annotations

import hashlib
import hmac

SIGNATURE_HEADER = "X-Signature"
_PREFIX = "sha256="


def compute_signature(secret: bytes, body: bytes) -> str:
    """Return the header value a legitimate sender would put on `body`."""
    digest = hmac.new(secret, body, hashlib.sha256).hexdigest()
    return f"{_PREFIX}{digest}"


def verify_signature(secret: bytes, body: bytes, header_value: str | None) -> bool:
    """True iff `header_value` is a valid signature of `body` under `secret`.

    Must be called on the exact raw bytes received — re-serialising parsed JSON
    can change whitespace/key order and break the signature.
    """
    if not header_value:
        return False
    expected = compute_signature(secret, body)
    # Constant-time: run time doesn't depend on how many leading characters match.
    return hmac.compare_digest(expected.encode(), header_value.strip().encode())
