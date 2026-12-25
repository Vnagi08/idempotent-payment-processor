"""Send the SAME signed webhook N times concurrently (a provider retry storm).

Usage:
    .venv\\Scripts\\python.exe scripts\\send_burst.py --event-id evt_burst --count 20
    .venv\\Scripts\\python.exe scripts\\send_burst.py --event-id evt_b2 --order-ref ord_b2

Reads WEBHOOK_SECRET from .env; API URL from --url or $API_PORT (default 8000).
Standard library only.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path


def read_secret(env_file: Path) -> str:
    for line in env_file.read_text(encoding="utf-8").splitlines():
        key, sep, value = line.partition("=")
        if sep and key.strip() == "WEBHOOK_SECRET":
            return value.strip()
    raise SystemExit(f"WEBHOOK_SECRET not found in {env_file}")


def post(url: str, body: bytes, signature: str) -> int:
    request = urllib.request.Request(  # noqa: S310 - URL is http(s) to our own local API
        url,
        data=body,
        method="POST",
        headers={"Content-Type": "application/json", "X-Signature": signature},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
            return int(response.status)
    except urllib.error.HTTPError as exc:
        return exc.code


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--event-id", required=True)
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--order-ref", default="ord_42", help="order the payment is for")
    port = os.environ.get("API_PORT", "8000")
    parser.add_argument("--url", default=f"http://127.0.0.1:{port}/webhooks/payments")
    args = parser.parse_args()
    if not args.url.startswith(("http://", "https://")):
        raise SystemExit("--url must be http(s)")

    secret = read_secret(Path(__file__).resolve().parent.parent / ".env")
    payload = {
        "event_id": args.event_id,
        "type": "payment.succeeded",
        "amount": 1999,
        "currency": "USD",
        "order_ref": args.order_ref,
        "created_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    body = json.dumps(payload, separators=(",", ":")).encode()
    signature = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()

    with ThreadPoolExecutor(max_workers=args.count) as pool:
        statuses = list(pool.map(lambda _: post(args.url, body, signature), range(args.count)))

    print(f"sent {args.count} copies of {args.event_id} concurrently -> {dict(Counter(statuses))}")


if __name__ == "__main__":
    main()
