r"""Simulate a payment provider's webhook traffic and check exactly-once end to end.

    .\tasks.ps1 simulate                       # 10,000 webhooks, ~30% duplicates
    .\tasks.ps1 simulate --events 2000 --concurrency 32

What is sent (one run = one random run id, so runs never collide):
    unique events   events * (1 - duplicate-ratio)        e.g. 7,000
      valid           each a payment for its OWN order      e.g. 6,975
      violations      a 2nd payment for an existing order   e.g. 25  -> must end in the DLQ
    duplicate copies  the rest, re-sends of unique events   e.g. 3,000
      ~1/3 in bursts  right next to the original: in flight AT THE SAME TIME
      the rest        scattered later (a provider retrying minutes after)

Everything is signed and posted to the API by a thread pool (--concurrency requests
in flight). Then the script waits until the worker group has no lag, reads the truth
from Postgres and GET /stats, the counters from Prometheus, and prints a report.

    PASS  <=>  orders created by this run == unique valid payments

Needs the compose stack (.\tasks.ps1 up) and reads WEBHOOK_SECRET, DATABASE_URL,
KAFKA_BOOTSTRAP_SERVERS, API_PORT, PROMETHEUS_PORT from .env / the environment.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import math
import os
import random
import secrets
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock
from typing import Any

import asyncpg  # type: ignore[import-untyped]
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError

ROOT = Path(__file__).resolve().parent.parent


# ----------------------------------------------------------------- configuration


def read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            key, sep, value = line.partition("=")
            if sep and not key.lstrip().startswith("#"):
                values[key.strip()] = value.strip()
    return values


def setting(env: dict[str, str], key: str, default: str) -> str:
    return os.environ.get(key) or env.get(key) or default


# ----------------------------------------------------------------- the plan


@dataclass(frozen=True, slots=True)
class Event:
    event_id: str
    body: bytes
    violation: bool


@dataclass
class Plan:
    run_id: str
    unique: list[Event]
    sends: list[Event]  # in send order, duplicates included
    burst_copies: int

    @property
    def valid(self) -> int:
        return sum(not e.violation for e in self.unique)

    @property
    def violations(self) -> int:
        return sum(e.violation for e in self.unique)


def _body(event_id: str, order_ref: str, amount: int, created_at: str) -> bytes:
    payload = {
        "event_id": event_id,
        "type": "payment.succeeded",
        "amount": amount,
        "currency": "EUR",
        "order_ref": order_ref,
        "created_at": created_at,
    }
    return json.dumps(payload, separators=(",", ":")).encode()


def make_plan(events: int, duplicate_ratio: float, violations: int, seed: int) -> Plan:
    rng = random.Random(seed)  # noqa: S311 - test data, not security
    run_id = f"sim_{secrets.token_hex(3)}"
    unique_count = round(events * (1 - duplicate_ratio))
    valid_count = unique_count - violations
    copies = events - unique_count
    if valid_count <= violations or copies < 0:
        raise SystemExit("not enough events for that many violations / duplicates")
    now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    # (sort key, event): position in the send order. Originals at 0, 1, 2, ...
    keyed: list[tuple[float, Event]] = []
    unique: list[Event] = []
    amounts: list[int] = []
    for i in range(valid_count):
        amount = rng.randrange(100, 100_000)
        amounts.append(amount)
        event = Event(
            f"evt_{run_id}_{i}", _body(f"evt_{run_id}_{i}", f"ord_{run_id}_{i}", amount, now), False
        )
        unique.append(event)
        keyed.append((float(i), event))

    # Violations: a second payment for an order that already has one. Sent after the
    # original - but on another partition (different key), so which of the two the
    # worker sees first is not guaranteed. Either way one creates the order and the
    # other is dead-lettered: the COUNTS are deterministic.
    for n, target in enumerate(rng.sample(range(valid_count), violations)):
        event_id = f"evt_{run_id}_dup_pay_{n}"
        body = _body(event_id, f"ord_{run_id}_{target}", amounts[target], now)
        event = Event(event_id, body, True)
        unique.append(event)
        keyed.append((rng.uniform(target + 1, valid_count), event))

    positions = {e.event_id: k for k, e in keyed}
    burst_copies = 0
    for _ in range(copies):
        event = rng.choice(unique)
        origin = positions[event.event_id]
        if rng.random() < 1 / 3:
            # Burst: right behind the original -> in flight concurrently with it.
            keyed.append((origin + rng.uniform(0.001, 0.5), event))
            burst_copies += 1
        else:
            keyed.append((rng.uniform(origin, valid_count + 1), event))

    keyed.sort(key=lambda item: item[0])
    return Plan(run_id, unique, [e for _, e in keyed], burst_copies)


# ----------------------------------------------------------------- sending


@dataclass
class SendResults:
    statuses: Counter[int] = field(default_factory=Counter)
    retries_503: int = 0
    first_accepted: dict[str, float] = field(default_factory=dict)  # event_id -> epoch s
    lock: Lock = field(default_factory=Lock)


def _post(url: str, body: bytes, signature: str) -> int:
    request = urllib.request.Request(  # noqa: S310 - our own local API, http(s) checked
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
    except OSError:
        return 0  # connection refused / reset: treat like 503, retry


def send_all(plan: Plan, url: str, secret: bytes, concurrency: int) -> SendResults:
    results = SendResults()

    def send(event: Event) -> None:
        signature = "sha256=" + hmac.new(secret, event.body, hashlib.sha256).hexdigest()
        status = 0
        for attempt in range(6):
            status = _post(url, event.body, signature)
            if status not in (0, 503):
                break
            with results.lock:
                results.retries_503 += 1
            time.sleep(0.2 * 2**attempt)  # what a provider does on 503 + Retry-After
        accepted_at = time.time()
        with results.lock:
            results.statuses[status] += 1
            if status == 202 and event.event_id not in results.first_accepted:
                results.first_accepted[event.event_id] = accepted_at

    # map() hands out work in list order: neighbours in plan.sends are in flight together.
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        for done, _ in enumerate(pool.map(send, plan.sends), start=1):
            if done % 2000 == 0:
                print(f"  sent {done:>6,}/{len(plan.sends):,}", flush=True)
    return results


# ----------------------------------------------------------------- waiting for the worker


async def _partitions(admin: AIOKafkaAdminClient, topic: str) -> list[TopicPartition]:
    [description] = await admin.describe_topics([topic])
    return [TopicPartition(topic, p["partition"]) for p in description["partitions"]]


async def wait_for_drain(bootstrap: str, topic: str, group: str, timeout: float) -> float:
    """Until the group's committed offsets reach the end of every partition."""
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    await admin.start()
    await consumer.start()
    started = time.monotonic()
    try:
        tps = await _partitions(admin, topic)
        zero_in_a_row, last_print = 0, 0.0
        while True:
            end = await consumer.end_offsets(tps)
            committed = await admin.list_consumer_group_offsets(group)
            lag = sum(
                end[tp] - max(committed[tp].offset if tp in committed else 0, 0) for tp in tps
            )
            elapsed = time.monotonic() - started
            zero_in_a_row = zero_in_a_row + 1 if lag == 0 else 0
            if zero_in_a_row >= 2:
                return elapsed
            if elapsed - last_print >= 5:
                print(f"  waiting for the worker: lag={lag:,} ({elapsed:.0f}s)", flush=True)
                last_print = elapsed
            if elapsed > timeout:
                raise SystemExit(f"worker did not drain within {timeout:.0f}s (lag={lag})")
            await asyncio.sleep(0.5)
    finally:
        await consumer.stop()
        await admin.close()


# ----------------------------------------------------------------- reading the results


def http_json(url: str) -> Any:
    with urllib.request.urlopen(url, timeout=10) as response:  # noqa: S310 - local only
        return json.loads(response.read())


class Prometheus:
    def __init__(self, base_url: str) -> None:
        self._base = base_url.rstrip("/")

    def vector(self, query: str) -> list[tuple[dict[str, str], float]]:
        url = f"{self._base}/api/v1/query?{urllib.parse.urlencode({'query': query})}"
        data = http_json(url)["data"]["result"]
        return [(item["metric"], float(item["value"][1])) for item in data]

    def total(self, query: str) -> float:
        return sum(value for _, value in self.vector(query))

    def by(self, query: str, label: str) -> dict[str, float]:
        return {metric.get(label, ""): value for metric, value in self.vector(query)}


@dataclass
class MetricsSnapshot:
    workers: int
    processed: float
    duplicates: dict[str, float]
    retries: float
    dlq: dict[str, float]
    crashes: float
    buckets: dict[str, float]  # le -> cumulative count, outcome="processed"

    @classmethod
    def take(cls, prom: Prometheus) -> MetricsSnapshot:
        return cls(
            workers=int(prom.total('sum(up{job="worker"})')),
            processed=prom.total("sum(events_processed_total)"),
            duplicates=prom.by("sum by (layer) (duplicates_skipped_total)", "layer"),
            retries=prom.total("sum(retries_total)"),
            dlq=prom.by("sum by (error_type) (dlq_total)", "error_type"),
            crashes=prom.total("sum(worker_crashes_total)"),
            buckets=prom.by('sum by (le) (processing_seconds_bucket{outcome="processed"})', "le"),
        )


def delta(after: dict[str, float], before: dict[str, float]) -> dict[str, float]:
    return {k: after.get(k, 0.0) - before.get(k, 0.0) for k in after.keys() | before.keys()}


def histogram_quantile(q: float, buckets: dict[str, float]) -> float | None:
    """Same estimate as PromQL's histogram_quantile: linear inside the bucket."""
    ordered = sorted(((float(le), count) for le, count in buckets.items()), key=lambda b: b[0])
    if not ordered or ordered[-1][1] <= 0:
        return None
    rank = q * ordered[-1][1]
    lower, below = 0.0, 0.0
    for upper, count in ordered:
        if count >= rank:
            if math.isinf(upper):
                return lower  # beyond the last finite bucket: its bound is all we know
            if count == below:
                return upper
            return lower + (upper - lower) * (rank - below) / (count - below)
        lower, below = upper, count
    return lower


def percentile(sorted_values: Sequence[float], q: float) -> float:
    """Nearest-rank percentile of an already sorted list."""
    index = max(0, math.ceil(q * len(sorted_values)) - 1)
    return sorted_values[index]


@dataclass
class DbFacts:
    orders: int
    processed_rows: int
    e2e_ms: list[float]  # accepted by API -> committed by worker, per unique event
    clock_offset_ms: float


async def _check_database(dsn: str) -> None:
    conn = await asyncpg.connect(dsn, timeout=5)
    try:
        if await conn.fetchval("SELECT to_regclass('public.processed_events')") is None:
            raise SystemExit(
                "connected to a Postgres WITHOUT our schema (no processed_events table).\n"
                "  Probably a different Postgres on the same port: set POSTGRES_PORT and\n"
                "  DATABASE_URL in .env to a free port (default 55432), then .\\tasks.ps1 up"
            )
    finally:
        await conn.close()


async def _check_kafka(bootstrap: str, topic: str) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=5000)
    await asyncio.wait_for(admin.start(), 10)
    try:
        if topic not in await admin.list_topics():
            raise SystemExit(f"Kafka topic {topic!r} does not exist (did redpanda-init run?)")
    finally:
        await admin.close()


def preflight(api: str, dsn: str, bootstrap: str, topic: str) -> None:
    """Fail in seconds, BEFORE sending anything, if a dependency is wrong or missing."""
    checks: list[tuple[str, str]] = []
    try:
        http_json(f"{api}/health")
    except OSError as exc:
        checks.append(("API", f"{api}/health unreachable ({exc!r}); is the stack up?"))
    try:
        asyncio.run(_check_database(dsn))
    except (OSError, TimeoutError, asyncpg.PostgresError) as exc:
        checks.append(
            (
                "Postgres",
                f"{exc!r}\n    DATABASE_URL must point at the compose Postgres (POSTGRES_PORT, "
                "default 55432).\n    'password authentication failed' usually means another "
                "Postgres owns that port.",
            )
        )
    try:
        asyncio.run(_check_kafka(bootstrap, topic))
    except (OSError, TimeoutError, KafkaError) as exc:
        checks.append(("Kafka", f"{bootstrap} unreachable ({exc!r})"))
    if checks:
        details = "\n".join(f"  {name}: {problem}" for name, problem in checks)
        raise SystemExit(f"preflight failed - nothing was sent:\n{details}")
    print("preflight ok: API, Postgres (our schema), Kafka topic")


async def read_db(dsn: str, plan: Plan, first_accepted: dict[str, float]) -> DbFacts:
    conn = await asyncpg.connect(dsn)
    try:
        # The rows are stamped by Postgres' clock (inside Docker's VM); ours is the
        # host's. Measure the offset once (error ~ half a round trip) and correct.
        sent = time.time()
        db_now: datetime = await conn.fetchval("SELECT clock_timestamp()")
        received = time.time()
        offset = db_now.timestamp() - (sent + received) / 2

        orders = await conn.fetchval(
            "SELECT count(*) FROM orders WHERE starts_with(order_ref, $1)", f"ord_{plan.run_id}_"
        )
        rows = await conn.fetch(
            "SELECT event_id, processed_at FROM processed_events WHERE starts_with(event_id, $1)",
            f"evt_{plan.run_id}_",
        )
    finally:
        await conn.close()
    e2e = sorted(
        (row["processed_at"].timestamp() - offset - first_accepted[row["event_id"]]) * 1000
        for row in rows
        if row["event_id"] in first_accepted
    )
    return DbFacts(int(orders), len(rows), e2e, offset * 1000)


# ----------------------------------------------------------------- report


def _ms(seconds: float | None) -> str:
    return "n/a" if seconds is None else f"{seconds * 1000:,.1f} ms"


def _check(ok: bool) -> str:
    return "ok" if ok else "MISMATCH"


def report(
    plan: Plan,
    sent: SendResults,
    send_seconds: float,
    drain_seconds: float,
    db: DbFacts,
    dlq_delta: int,
    before: MetricsSnapshot | None,
    after: MetricsSnapshot | None,
) -> bool:
    total = len(plan.sends)
    duplicates = total - len(plan.unique)
    accepted = sent.statuses.get(202, 0)
    line = "-" * 64
    print()
    print(line)
    print(f" simulation {plan.run_id}")
    print(line)
    rate = total / send_seconds
    statuses = dict(sorted(sent.statuses.items()))
    print(f" sent                  {total:>8,}   ({rate:,.0f} req/s, {send_seconds:.1f}s)")
    print(f"   API statuses        {statuses}  (503 retries: {sent.retries_503})")
    print(f" unique events         {len(plan.unique):>8,}")
    print(f"   valid payments      {plan.valid:>8,}")
    print(f"   rule violations     {plan.violations:>8,}   (2nd payment for an order)")
    bursts = plan.burst_copies
    print(f" duplicate copies      {duplicates:>8,}   ({bursts:,} sent in concurrent bursts)")
    print(f" drained in            {drain_seconds:>8.1f}s after the last send")
    print(line)
    if before is not None and after is not None:
        dups = delta(after.duplicates, before.duplicates)
        dlq = {k: v for k, v in delta(after.dlq, before.dlq).items() if v}
        buckets = delta(after.buckets, before.buckets)
        skipped = dups.get("redis", 0) + dups.get("db", 0)
        processed = after.processed - before.processed
        print(f" workers scraped       {after.workers:>8}")
        print(f" processed             {processed:>8,.0f}")
        print(f" duplicates skipped    {skipped:>8,.0f}")
        print(f"   by redis            {dups.get('redis', 0):>8,.0f}")
        print(f"   by db (UNIQUE)      {dups.get('db', 0):>8,.0f}")
        print(f" retries               {after.retries - before.retries:>8,.0f}")
        print(f" worker crashes        {after.crashes - before.crashes:>8,.0f}")
        print(f" DLQ (metric)          {sum(dlq.values()):>8,.0f}   {dlq}")
        print(" worker processing time, outcome=processed (Prometheus histogram):")
        print(
            f"   p50 {_ms(histogram_quantile(0.50, buckets))}   "
            f"p95 {_ms(histogram_quantile(0.95, buckets))}   "
            f"p99 {_ms(histogram_quantile(0.99, buckets))}"
        )
    else:
        processed, skipped = float("nan"), float("nan")
        print(" (Prometheus unreachable: metric lines skipped)")
    print(line)
    print(f" DLQ (GET /stats)      {dlq_delta:>8,}   (new messages in the DLQ topic)")
    print(f" orders in DB          {db.orders:>8,}")
    print(f" processed_events rows {db.processed_rows:>8,}")
    if db.e2e_ms:
        e2e = db.e2e_ms
        print(" end-to-end latency, 202 accepted -> committed in Postgres (per unique event):")
        print(
            f"   p50 {percentile(e2e, 0.50):,.1f} ms   p95 {percentile(e2e, 0.95):,.1f} ms   "
            f"p99 {percentile(e2e, 0.99):,.1f} ms   mean {statistics.fmean(e2e):,.1f} ms   "
            f"max {e2e[-1]:,.1f} ms"
        )
        print(f"   (clock offset Postgres - host corrected: {db.clock_offset_ms:+.1f} ms)")
    print(line)
    print(" consistency checks:")
    checks = {
        "every webhook got 202": accepted == total,
        "orders == valid payments": db.orders == plan.valid,
        "processed_events rows == valid payments": db.processed_rows == plan.valid,
        "DLQ delta == violations": dlq_delta == plan.violations,
    }
    if before is not None and after is not None:
        checks["processed metric == valid payments"] = processed == plan.valid
        checks["skipped == sent - unique"] = skipped == duplicates
    for name, ok in checks.items():
        print(f"   {_check(ok):<9} {name}")
    passed = db.orders == plan.valid
    print(line)
    verdict = "PASS" if passed else "FAIL"
    print(
        f" {verdict}: orders {db.orders:,} == unique valid payments {plan.valid:,}"
        if passed
        else f" {verdict}: orders {db.orders:,} != unique valid payments {plan.valid:,}"
    )
    print(line)
    return passed


# ----------------------------------------------------------------- main


def main() -> int:
    env = read_env_file(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--events", type=int, default=10_000, help="webhooks to send in total")
    parser.add_argument("--duplicate-ratio", type=float, default=0.30)
    parser.add_argument("--violations", type=int, default=25, help="2nd payments for an order")
    parser.add_argument("--concurrency", type=int, default=64, help="requests in flight")
    parser.add_argument("--seed", type=int, default=None, help="for a reproducible plan")
    parser.add_argument("--timeout", type=float, default=600, help="max seconds to drain")
    api_port = setting(env, "API_PORT", "8000")
    prom_port = setting(env, "PROMETHEUS_PORT", "9090")
    parser.add_argument("--api", default=f"http://127.0.0.1:{api_port}")
    parser.add_argument("--prometheus", default=f"http://127.0.0.1:{prom_port}")
    args = parser.parse_args()
    if not args.api.startswith(("http://", "https://")):
        raise SystemExit("--api must be http(s)")

    secret = setting(env, "WEBHOOK_SECRET", "")
    if not secret:
        raise SystemExit("WEBHOOK_SECRET not set (.env)")
    dsn = setting(env, "DATABASE_URL", "").replace("postgresql+asyncpg://", "postgresql://")
    bootstrap = setting(env, "KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    topic = setting(env, "KAFKA_TOPIC", "payment-events")
    group = setting(env, "KAFKA_CONSUMER_GROUP", "payment-workers")

    preflight(args.api, dsn, bootstrap, topic)
    seed = args.seed if args.seed is not None else secrets.randbelow(2**31)
    plan = make_plan(args.events, args.duplicate_ratio, args.violations, seed)
    print(
        f"plan {plan.run_id} (seed {seed}): {len(plan.sends):,} webhooks, "
        f"{len(plan.unique):,} unique, {plan.violations} violations"
    )

    prom = Prometheus(args.prometheus)
    try:
        before: MetricsSnapshot | None = MetricsSnapshot.take(prom)
    except OSError as exc:
        print(f"  Prometheus not reachable ({exc!r}); continuing without metrics")
        before = None
    stats_before = http_json(f"{args.api}/stats")

    started = time.monotonic()
    sent = send_all(plan, f"{args.api}/webhooks/payments", secret.encode(), args.concurrency)
    send_seconds = time.monotonic() - started

    drain_seconds = asyncio.run(wait_for_drain(bootstrap, topic, group, args.timeout))
    after: MetricsSnapshot | None = None
    if before is not None:
        print("  waiting for Prometheus to scrape the final counters ...", flush=True)
        time.sleep(12)  # > 2 scrape intervals (5s)
        after = MetricsSnapshot.take(prom)
    stats_after = http_json(f"{args.api}/stats")
    db = asyncio.run(read_db(dsn, plan, sent.first_accepted))

    dlq_delta = int(stats_after["dead_letters"]) - int(stats_before["dead_letters"])
    passed = report(plan, sent, send_seconds, drain_seconds, db, dlq_delta, before, after)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
