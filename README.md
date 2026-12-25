# Idempotent Payment Event Processor

**Payment webhooks arrive more than once. Orders must not be paid more than once.** A
webhook → Kafka → worker pipeline that applies every payment event's effect **exactly
once**, through duplicates, concurrent deliveries, worker crashes, database outages, a
Redis outage and poison messages. Each of those is backed by a test.

[![CI](https://github.com/Vnagi08/idempotent-payment-processor/actions/workflows/ci.yml/badge.svg)](https://github.com/Vnagi08/idempotent-payment-processor/actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.12%2B-blue)
![license](https://img.shields.io/badge/license-MIT-lightgrey)
![mypy](https://img.shields.io/badge/mypy-strict-blue)
![ruff](https://img.shields.io/badge/lint-ruff-informational)

FastAPI · Pydantic v2 · Kafka (Redpanda) · aiokafka · Redis · PostgreSQL · SQLAlchemy 2.0
(asyncpg) · Alembic · Prometheus · pytest + testcontainers · Docker Compose

![20 copies of one webhook: 19 duplicates skipped, 1 event processed, 1 order](docs/media/demo.gif)

*The same webhook sent 20 times at once → 1 processed, 19 skipped, exactly 1 order.*
**▶ [Narrated walkthrough, 3 min](https://youtu.be/-mqStcnG4Jk)** (voice-over + captions) ·
[full silent demo, 2 min](#demo)

> CI ([`ci.yml`](.github/workflows/ci.yml)) runs on every push and pull request: ruff,
> mypy --strict, 205 unit tests, and 13 integration tests against real PostgreSQL, Redis
> and Redpanda containers (testcontainers).

---

## Contents

- [The problem](#the-problem)
- [Demo](#demo)
- [Architecture](#architecture)
- [How exactly-once is guaranteed, layer by layer](#how-exactly-once-is-guaranteed-layer-by-layer)
- [Failure scenarios and the tests that prove them](#failure-scenarios-and-the-tests-that-prove-them)
- [Simulation: 10,000 webhooks, 30% duplicates](#simulation-10000-webhooks-30-duplicates)
- [Observability](#observability) (incl. [screenshots](#screenshots))
- [Design decisions and trade-offs](#design-decisions-and-trade-offs)
- [Bugs found during development](#bugs-found-during-development)
- [Known limitations and next steps](#known-limitations--next-steps)
- [How to run](#how-to-run)
- [Project structure](#project-structure)
- [Learning notes](#learning-notes)

---

## The problem

Payment providers (Stripe, Adyen, PayPal, …) send a webhook when a payment succeeds. They
guarantee **at-least-once** delivery, not exactly-once:

* if our 200/202 is slow or lost, they **retry**, sometimes minutes later, sometimes
  several copies at once;
* our own queue redelivers after a worker crash or a consumer-group rebalance;
* a provider may simply send the same event twice.

A naive handler (`receive → mark order paid → insert payment`) turns each duplicate into
a **double payment**, a double refund, or a corrupted order state. The goal here is the
**exactly-once effect**: deliveries may repeat, but each `event_id` changes the database
at most once and is never lost.

---

## Demo

**▶ [Watch the narrated walkthrough on YouTube](https://youtu.be/-mqStcnG4Jk)** (3:02): six
scenes with an offline voice-over and burned-in captions. Source file:
[demo_narrated.mp4](docs/media/demo_narrated.mp4) (1920×1080, 3.9 MB) ·
[script](docs/media/demo_script.md) · [captions as .srt](docs/media/demo_narrated.srt).
The footage is real: 20 duplicate webhooks, a Postgres outage, a 10,000-webhook run on 3
workers (PASS) and the 218-test suite, plus cards for the problem, the architecture and the
Prometheus graphs. It is built by
[`docs/media/narrated/record_narrated.ps1`](docs/media/narrated/record_narrated.ps1):
VHS footage, Playwright cards, [piper](https://github.com/rhasspy/piper) text-to-speech,
ffmpeg. Nothing is hand-recorded or hand-edited. To narrate it yourself instead, see
[RECORDING_GUIDE.md](docs/media/RECORDING_GUIDE.md).

**[demo.mp4](docs/media/demo.mp4)** (2:02, 1280×720, 0.6 MB, silent), four segments recorded
against the running compose stack:

| # | Segment | What you see |
|---|---|---|
| 1 | Duplicate burst | 20 copies of one signed webhook → worker log: 19 `duplicate skipped (redis)`, 1 `event processed` → Postgres: 1 row, `paid` |
| 2 | Failure recovery | Postgres stopped, webhook still accepted (202) → retries 1–4 with backoff (`gaierror`) → Postgres started → processed on attempt 5 → 1 order |
| 3 | Simulation | `simulate --events 2000` with 30% duplicates and rule violations → `PASS: orders 1,375 == 1,375 valid payments`, 6/6 checks |
| 4 | Unit tests | `pytest -m 'not integration'` → 205 passed (the 13 integration tests need Docker; they run in [CI](.github/workflows/ci.yml)) |

Nothing is hand-recorded. The segments are [VHS](https://github.com/charmbracelet/vhs)
scripts in [`docs/media/tapes/`](docs/media/tapes/), and
[`docs/media/record.ps1`](docs/media/record.ps1) rebuilds the GIF, the MP4 and the
screenshots from a running stack (`.\tasks.ps1 up`, then `.\docs\media\record.ps1`).

---

## Architecture

```mermaid
flowchart LR
    P[Payment provider] -- "POST /webhooks/payments<br/>X-Signature: sha256=…" --> API

    subgraph API["API (FastAPI)"]
        direction TB
        S[HMAC check on raw body] --> V[Pydantic validation] --> PUB[publish, acks=all]
    end

    PUB -- "key = event_id" --> K[("Kafka topic<br/>payment-events<br/>3 partitions")]

    subgraph WG["Workers: consumer group payment-workers, manual commits, 1 per partition"]
        W["worker × N"]
    end

    K --> W
    W <-- "lease / done / dead<br/>delivery count" --> R[("Redis<br/>fast path")]
    W -- "effect + processed_events<br/>ONE transaction" --> PG[("PostgreSQL<br/>source of truth<br/>UNIQUE event_id")]
    W -- "permanent failures,<br/>crash loops" --> DLQ[("Kafka topic<br/>payment-events-dlq")]
    API -. "/metrics" .-> PROM[Prometheus]
    W -. ":9100/metrics" .-> PROM
    API -- "GET /stats" --> PG
```

Clean Architecture: `domain` (Money, Order, rules) ← `application` (use cases + ports) ←
`infrastructure` (Kafka, Redis, Postgres, Prometheus adapters) ← `interfaces` (API, worker).
Inner layers never import outer ones, and a test enforces it
(`tests/unit/test_architecture.py`).

### One event, end to end

```mermaid
sequenceDiagram
    autonumber
    participant P as Provider
    participant A as API
    participant K as Kafka
    participant W as Worker
    participant R as Redis
    participant D as Postgres
    participant Q as DLQ

    P->>A: POST webhook (raw body + HMAC)
    A->>A: verify HMAC (constant time) → 401 if bad
    A->>A: validate payload → 422 if bad
    A->>K: publish key=event_id, acks=all
    alt broker unavailable
        A-->>P: 503 + Retry-After (provider retries)
    else acknowledged
        A-->>P: 202 Accepted
    end

    K->>W: deliver (partition chosen by event_id)
    W->>R: INCR deliveries:{id}
    alt count > MAX_DELIVERIES (crash loop)
        W->>Q: publish error_type=CrashLoop
        W->>R: SET idem:{id} = dead
        W->>K: commit offset+1
    else normal delivery
        W->>R: SET idem:{id} = processing:token NX EX 30
        alt acquired the lease
            W->>D: BEGIN, INSERT processed_events(event_id), apply effect, COMMIT
            alt committed
                W->>R: SET idem:{id} = done (EX 7d)
            else UNIQUE violation (already applied earlier)
                D-->>W: duplicate, rollback
                W->>R: SET idem:{id} = done (EX 7d)
            else business rule broken
                D-->>W: rollback, permanent error
                W->>Q: publish original bytes + error headers
                W->>R: SET idem:{id} = dead
            end
        else key = done / dead
            Note over W: duplicate → skip
        else key = processing (another worker)
            Note over W: wait and re-check, never commit while in progress
        end
        W->>R: DEL deliveries:{id}
        W->>K: commit offset+1 (only after a final outcome)
    end
```

---

## How exactly-once is guaranteed, layer by layer

Each layer handles one class of failure. Only one of them, the Postgres constraint, has
to be right for correctness. The others make the system fast, available and unstuck.

| # | Layer | What it guarantees | Key detail |
|---|---|---|---|
| 1 | **HMAC signature** | Only the provider can create events | HMAC-SHA256 over the **raw body**, checked *before* parsing, `hmac.compare_digest` (constant time). 401 → never parsed, never published |
| 2 | **202 only after the Kafka ack** | An accepted webhook is never lost | `acks=all` + idempotent producer. If the broker is down → 503 + `Retry-After`, so the provider retries (this can create duplicates, which the next layers absorb) |
| 3 | **Kafka keying by `event_id`** | All copies of one event are processed in order, by one consumer | Same key → same partition → one group member at a time. Copies never race inside the normal flow |
| 4 | **Redis lease** (fast path) | Most duplicates stop before touching the DB; concurrent copies don't both run | `SET idem:{id} processing:<token> NX EX 30`: atomic, exactly one winner. The **token** makes release a Lua compare-and-delete, so a slow worker never deletes someone else's lease. Markers: `done` (7-day TTL), `dead` |
| 5 | **Postgres `UNIQUE(event_id)` + one transaction** | **The guarantee.** An event's effect commits at most once, all or nothing | `INSERT processed_events` first, then the business write, then one `COMMIT`. A second copy violates `uq_processed_events_event_id` → `DUPLICATE`. A failure rolls back both |
| 6 | **Offset commit order** | An event is never skipped | Commit `offset+1` only *after* a final outcome (processed, duplicate, or durably dead-lettered). `IN_PROGRESS` (another worker's lease) is waited on, never committed. Failure → exception → no commit → redelivery |
| 7 | **Retries vs DLQ** | Transient failures recover, permanent ones don't block the partition | Transient (DB/Redis/broker down): exponential backoff with full jitter, 8 attempts. Permanent (bad payload, broken business rule): DLQ → mark `dead` → commit. **Exhausted retries: no DLQ, no commit**, because the event is fine and the dependency isn't |
| 8 | **Crash-loop guard** | A message that crashes the worker can't block its partition forever | `INCR deliveries:{id}` per delivery (outside the process, which dies). After `MAX_DELIVERIES` (5) → DLQ `error_type=CrashLoop`. Exhausted retries are "forgiven" (an outage isn't the event's fault). An in-process supervisor restarts the worker with backoff |
| 9 | **Degraded mode** | Redis down ≠ outage, and still exactly once | Any Redis failure → skip the fast path, run the transaction without a lease. Layer 5 alone decides. Cost: duplicates hit the DB. Visible as `redis_unavailable_total` |

The crash that Redis alone can't handle, *after the DB commit and before `mark_done`*,
is covered by layer 5. The lease expires, the redelivery inserts the same `event_id`, and
the UNIQUE constraint says `DUPLICATE`. This is tested on real Postgres and Redis
(`test_crash_after_db_commit_before_mark_done_still_yields_one_order`).

---

## Failure scenarios and the tests that prove them

| # | Scenario | Behaviour | Test(s) |
|---|---|---|---|
| 1 | Missing / wrong HMAC signature | 401, never parsed, never published | `test_missing_signature_returns_401`, `test_wrong_signature_returns_401`, `test_signature_checked_before_parsing`; real Kafka: `test_rejected_webhooks_never_reach_kafka_and_stats_reads_real_sources` |
| 2 | Signed but malformed JSON / invalid fields | 422, never published | `test_signed_but_malformed_json_returns_422`, `test_signed_but_invalid_payload_returns_422`, `test_rejected_webhooks_are_not_enqueued`; real Kafka: same integration test as #1 |
| 3 | Kafka unavailable when the webhook arrives | 503 + `Retry-After`, nothing recorded; the provider retries | `test_queue_unavailable_returns_503_with_retry_after`, `test_publish_failure_propagates_and_nothing_is_recorded` |
| 4 | Provider sends the same event again (sequential) | Published again; worker skips via Redis `done` | `test_same_event_ingested_twice_is_published_twice`, `test_second_delivery_is_skipped_as_duplicate`, `test_same_event_twice_gives_one_order_and_one_processed_row` |
| 5 | Same event delivered concurrently | Exactly one acquires the lease (SET NX) | `test_set_nx_lets_exactly_one_through` (vs `test_naive_get_then_set_lets_every_delivery_reach_the_database`), `test_concurrent_deliveries_in_separate_transactions_commit_once` |
| 6 | Another worker holds the lease | Wait (`IN_PROGRESS`), don't commit; take over when the lease expires | `test_event_under_another_workers_lease_is_skipped`, `test_in_progress_waits_and_does_not_count_as_an_attempt`, `test_in_progress_takes_over_after_lease_expires` |
| 7 | Redis forgot the event (TTL / flush) | UNIQUE(event_id) → DUPLICATE → `mark_done` | `test_duplicate_detected_by_unique_constraint_when_redis_has_no_record`, `test_duplicate_caught_by_db_is_labelled_db` |
| 8 | Crash after the DB commit, before `mark_done` | Lease expires → redelivery → UNIQUE catches it → 1 order | `test_crash_after_db_commit_before_mark_done_still_yields_one_order` |
| 9 | Business write fails mid-transaction | Everything rolled back, incl. the `processed_events` row | `test_failed_business_write_rolls_back_processed_events_row`, `test_failure_after_business_write_rolls_back_everything` |
| 10 | Postgres down (transient) | Retry with full-jitter backoff; recovers with 1 order | `test_transient_db_failure_is_retried_until_it_succeeds`, `test_postgres_outage_is_retried_and_recovers_with_exactly_one_order` |
| 11 | Transient failure that never ends | `RetriesExhaustedError`: no DLQ, no commit; redelivered after restart | `test_retry_stops_at_max_attempts_and_is_not_dead_lettered`, `test_offset_not_committed_when_retries_are_exhausted` |
| 12 | Malformed / unknown-type message on the topic | DLQ immediately (1 attempt), commit, next message | `test_poison_message_is_dead_lettered_once_and_never_retried`, `test_unknown_event_type_is_dead_lettered`, `test_poison_and_rule_breaking_events_land_in_dlq_once_and_worker_continues` |
| 13 | Business-rule violation (2nd payment, over-refund, unknown order) | DLQ → mark dead → commit; redelivery skipped as already dead | `test_business_rule_violation_is_permanent_and_nothing_is_written`, `test_second_payment_for_existing_order_is_dead_lettered_then_marked_dead`, `test_redelivered_dead_event_is_skipped_not_dead_lettered_again` |
| 14 | DLQ publish fails | Retried; if it never works: raise, nothing marked dead, no commit | `test_dlq_publish_is_retried`, `test_dlq_publish_failing_for_good_raises_and_nothing_is_marked_dead`, `test_offset_not_committed_when_the_dlq_publish_fails` |
| 15 | Lease expired mid-transaction, someone else took it | Compare-and-delete leaves the other worker's lease alone | `test_release_never_deletes_another_workers_lease`, `test_release_after_expiry_does_not_delete_the_new_owners_lease` |
| 16 | Offset commit rejected after a rebalance | Warning; keep consuming; redelivery is a duplicate by design | `test_rejected_commit_after_rebalance_does_not_crash_the_loop` |
| 17 | Unclassified exception (a bug) | Not retried, not dead-lettered, no commit; lease released | `test_unclassified_error_is_neither_retried_nor_dead_lettered`, `test_each_crash_released_its_lease_so_redelivery_need_not_wait` |
| 18 | An event crashes the worker on every delivery (poison pill) | After `MAX_DELIVERIES` → DLQ `CrashLoop` → commit → next event | `test_poison_pill_is_dead_lettered_as_crash_loop_after_max_deliveries`, `test_event_that_always_crashes_the_worker_is_dead_lettered_as_crash_loop` |
| 19 | A long outage shouldn't count as a crash | `RetriesExhaustedError` forgives the delivery | `test_retries_exhausted_does_not_count_against_the_event` |
| 20 | Redis down entirely | Degraded mode: skip the fast path, DB decides; still exactly once | `test_try_acquire_down_processes_through_the_database`, `test_get_status_down_falls_back_to_the_database_duplicate_check`, `test_redis_fully_down_concurrent_copies_still_apply_once`, `test_redis_down_sequential_and_concurrent_copies_apply_once`, `test_redis_down_is_not_retried_the_database_decides` |
| 21 | Redis fails right after the DB commit | Warning; outcome stands; lease released | `test_mark_done_down_is_a_warning_not_a_failure`, `test_mark_done_failing_after_commit_releases_lease_then_db_detects_duplicate` |
| 22 | Delivery counter (Redis) down | Guard skipped for that delivery, message processed | `test_counter_unavailable_skips_the_guard_not_the_message` |
| 23 | `/stats` source down | 503 + `Retry-After` | `test_stats_source_down_is_503_with_retry_after` |
| 24 | 10,000 webhooks, 30% duplicates, concurrent bursts, rule violations, 1 and 3 workers | 6,975 orders, 25 DLQ, 3,000 skipped | `scripts/simulate_duplicates.py` ([below](#simulation-10000-webhooks-30-duplicates)) |

Integration tests (`tests/integration/`, marked `integration`) run against real
PostgreSQL, Redis and Redpanda containers via testcontainers. They pause containers,
point clients at closed ports, and run the real worker and supervisor.

---

## Simulation: 10,000 webhooks, 30% duplicates

`scripts/simulate_duplicates.py` (`.\tasks.ps1 simulate`) runs against the full Docker
Compose stack. It sends:

* 7,000 unique events: **6,975 valid payments** (each its own order) and **25 rule
  violations** (a second payment for an already-paid order, which must end in the DLQ);
* 3,000 duplicate copies: about a third in **bursts** (in flight at the same time as the
  original), the rest scattered later;

It signs every webhook and posts them from 64 concurrent threads. Then it waits until the
consumer group has zero lag, and reads the results:
* the **truth** from Postgres and `GET /stats`;
* the counters from Prometheus.

**PASS ⇔ orders created == unique valid payments.**

These are the real outputs from 24 Dec 2026, on one laptop (Windows 11, Docker Desktop):

<details open>
<summary><b>1 worker</b></summary>

```
 sent                    10,000   (344 req/s, 29.1s)
   API statuses        {202: 10000}  (503 retries: 0)
 unique events            7,000
   valid payments         6,975
   rule violations           25   (2nd payment for an order)
 duplicate copies         3,000   (986 sent in concurrent bursts)
 drained in                70.2s after the last send
 workers scraped              1
 processed                6,975
 duplicates skipped       3,000
   by redis               3,000
   by db (UNIQUE)             0
 retries                      0
 worker crashes               0
 DLQ (metric)                25   {'BusinessRuleViolationError': 25.0}
 worker processing time, outcome=processed (Prometheus histogram):
   p50 10.6 ms   p95 23.6 ms   p99 24.8 ms
 DLQ (GET /stats)            25   (new messages in the DLQ topic)
 orders in DB             6,975
 processed_events rows    6,975
 end-to-end latency, 202 accepted -> committed in Postgres (per unique event):
   p50 42,249.9 ms   p95 70,104.4 ms   p99 70,233.6 ms   mean 39,282.3 ms   max 70,267.0 ms
 consistency checks: 6/6 ok
 PASS: orders 6,975 == unique valid payments 6,975
```
</details>

<details open>
<summary><b>3 workers</b> (<code>docker compose up -d --scale worker=3</code>)</summary>

```
 sent                    10,000   (256 req/s, 39.1s)
   API statuses        {202: 10000}  (503 retries: 0)
 unique events            7,000
   valid payments         6,975
   rule violations           25   (2nd payment for an order)
 duplicate copies         3,000   (986 sent in concurrent bursts)
 drained in                 8.9s after the last send
 workers scraped              3
 processed                6,975
 duplicates skipped       3,000
   by redis               3,000
   by db (UNIQUE)             0
 retries                      0
 worker crashes               0
 DLQ (metric)                25   {'BusinessRuleViolationError': 25.0}
 worker processing time, outcome=processed (Prometheus histogram):
   p50 16.7 ms   p95 24.4 ms   p99 31.6 ms
 DLQ (GET /stats)            25   (new messages in the DLQ topic)
 orders in DB             6,975
 processed_events rows    6,975
 end-to-end latency, 202 accepted -> committed in Postgres (per unique event):
   p50 6,975.1 ms   p95 10,854.5 ms   p99 11,467.6 ms   mean 6,150.6 ms   max 11,537.4 ms
 consistency checks: 6/6 ok
 PASS: orders 6,975 == unique valid payments 6,975
```
</details>

### What the numbers mean

| | 1 worker | 3 workers |
|---|---|---|
| **Correctness** | **PASS**: 6,975 orders, 25 DLQ, 3,000 duplicates skipped | **PASS**: identical |
| **Processing latency** (per message, inside the worker) p50 / p99 | **10.6 ms / 24.8 ms** | **16.7 ms / 31.6 ms** |
| **Drain time** after the last webhook (the scaling result) | **70.2 s** | **8.9 s** |
| End-to-end, 202 → committed, p50 / p99 (*backlog-driven*) | 42.2 s / 70.2 s | 7.0 s / 11.5 s |

* **Processing latency** is the honest per-message cost: about 11 ms for a lease
  acquire, the transaction and the `done` marker.
* **The end-to-end numbers are queueing, not processing.** In this burst test the API
  accepted 10,000 webhooks in 29 s, about 3× faster than one worker drains them
  (~100 msg/s). So each event mostly waited behind the backlog. They measure how far
  behind the workers fell, not how slow an event is. With steady traffic below capacity,
  end-to-end ≈ processing latency plus a few ms of Kafka.
* **Scaling: 3 workers cut the drain from 70 s to 9 s.** One worker per partition. The
  topic has 3 partitions, so a 4th worker would sit idle.
* Per-message latency went *up* with 3 workers (10.6 → 16.7 ms p50). They share one
  Postgres and one Redis, so the bottleneck moves towards the database.
* **0 duplicates reached the DB layer**, because keying by `event_id` keeps every copy on
  one partition, so Redis always sees `done` first. The DB layer is for the cases Redis
  can't handle (expired markers, crash between commit and `mark_done`, Redis down), and
  each of those has its own test.
* Laptop numbers: the simulator, the API and the workers share one machine's CPUs. Read
  the *shape*, not absolute capacity.

A fresh clone of this repo passes the simulation from an empty stack
(`.\tasks.ps1 simulate --events 2000`: 1,375 orders == 1,375 valid payments).

---

## Observability

**Structured JSON logs.** API and worker write one line per message or request, with
correlation fields attached automatically through `contextvars`:

```json
{"ts": "2026-12-24T13:41:47.238+00:00", "level": "WARNING", "logger": "payment_events.worker", "message": "moved to dead-letter queue", "topic": "payment-events", "partition": 1, "offset": 6539, "event_id": "evt_sim_3641c0_dup_pay_0", "delivery": 1, "attempt": 1, "dlq_partition": 0, "dlq_offset": 47, "error_type": "BusinessRuleViolationError", "error_message": "InvalidOrderStateError: order ord_sim_3641c0_5935 cannot be paid from status paid", "attempts": 1, "duration_ms": 7.29, "outcome": "dead_lettered"}
```

**Prometheus metrics**: `GET /metrics` on the API, `:9100/metrics` on each worker.
Prometheus (in compose, http://localhost:9090) discovers every worker replica through
Docker DNS.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `events_received_total` | counter | `result` = accepted / invalid_signature / invalid_payload / queue_unavailable | API verdicts |
| `events_processed_total` | counter | | effects committed |
| `duplicates_skipped_total` | counter | `layer` = redis / db | where a duplicate was caught |
| `retries_total` | counter | `operation` = process / dead_letter | transient failures retried |
| `dlq_total` | counter | `error_type` | messages dead-lettered (incl. `CrashLoop`) |
| `processing_seconds` | histogram | `outcome` | per-message processing time |
| `worker_crashes_total` | counter | | consume loop crashed and was restarted |
| `redis_unavailable_total` | counter | `operation` | degraded-mode fallbacks |

**`GET /stats`**: durable counts from the stores of record, not from counters that reset
on restart:

```json
{"orders": 6975, "refunds": 0, "processed_events": 6975, "dead_letters": 25}
```

Row counts come from one SQL statement (one snapshot). `dead_letters` is the sum of
end − beginning offsets of the DLQ topic, and reading it never auto-creates the topic.

### Screenshots

Taken with a headless browser (Playwright) right after a 2,000-event simulation
(`docs/media/capture_screenshots.py`).

**Events processed per second.** The spike is the simulation being drained:

![Prometheus: sum(rate(events_processed_total[30s]))](docs/media/prometheus-events-processed.png)

**Duplicates skipped, by layer.** With Redis up, the lease catches all of them; `db`
(the UNIQUE-constraint backstop) stays at zero:

![Prometheus: sum by (layer) (rate(duplicates_skipped_total[30s]))](docs/media/prometheus-duplicates-by-layer.png)

**Dead-lettered messages, by error type** (cumulative since the worker started). The
step from 25 to 50 is this run's 25 deliberate rule violations:

![Prometheus: sum by (error_type) (dlq_total)](docs/media/prometheus-dlq.png)

**`GET /stats`**, counted from Postgres and the DLQ topic:

![GET /stats JSON](docs/media/stats.png)

---

## Design decisions and trade-offs

**Exactly-once *effect*, not exactly-once *delivery*.** Exactly-once delivery across an
HTTP provider, a broker and a database isn't achievable: any ack can be lost, so someone
must retry. We accept at-least-once delivery everywhere and make the **effect**
idempotent at the one place that matters, a transaction keyed by `event_id`. Kafka's own
"exactly-once semantics" (transactions) only covers Kafka-to-Kafka. It doesn't make a
Postgres write happen once.

**Redis is the fast path; Postgres is the source of truth.** Redis stops ~all duplicates
in ~1 ms and keeps concurrent copies from doing work twice. But Redis can lose keys
(TTL, eviction, restart, no persistence here) and can be down. Correctness therefore never
depends on it: the UNIQUE constraint decides. Redis down → degraded mode, not an outage.

**Wait on someone else's lease, don't skip it.** If a copy finds `processing`, committing
its offset ("skip, someone else has it") would lose the event when that someone has
crashed. So the worker waits and re-checks. Either the holder finishes (→ duplicate) or
its lease expires (→ we take over). Cost: in the crash case a partition can stall for up
to one lease TTL (30 s).

**Crash and redeliver vs DLQ on exhausted retries.** Retries running out means a
dependency is still down. The event is fine, so it does **not** go to the DLQ. The worker
stops without committing and resumes after the outage. Only *permanent* failures (bad
payload, broken business rule, crash loop) are dead-lettered. Otherwise a 10-minute
Postgres outage would fill the DLQ with healthy payments.

**Dead marker only after the DLQ publish is acknowledged.** Order: DLQ publish (acks=all)
→ `SET idem:{id} = dead` → offset commit. If the publish fails, nothing is marked and
nothing is committed, so the redelivery dead-letters it again. Marking `dead` first would
let a crash hide the event in neither place.

**Kafka (Redpanda) vs RabbitMQ.**

| | Kafka | RabbitMQ |
|---|---|---|
| Per-key ordering with parallel consumers | ✅ key → partition → one consumer | ❌ competing consumers reorder (needs consistent-hash exchange + care) |
| Replay / reprocessing | ✅ retained log, reset offsets, replay the DLQ | ❌ a message is gone once acked |
| Back-pressure visibility | ✅ lag = end offset − committed offset | queue depth |
| Built-in DLQ / per-message retry | ❌ we built it (DLQ topic, retries in the worker) | ✅ dead-letter exchanges, TTL, redelivery counts |
| Operational weight | heavier (Redpanda helps: single binary) | lighter |

We picked Kafka for per-key ordering, which is what keeps every copy of an event on one
consumer, and for replay. The price is building retries and the DLQ ourselves.
**Redpanda** is used locally because it speaks the Kafka API from a single container
without ZooKeeper or KRaft setup.

Smaller decisions are in each day's notes, e.g. [Day 5 §3](docs/learning/day5-retries-dlq.md)
and [Day 6 §3](docs/learning/day6-observability-simulation.md).

---

## Bugs found during development

| Day | Bug | How it showed up | Fix |
|---|---|---|---|
| 2 | **A rebalance crashed the worker.** A commit after a group rebalance raised `CommitFailedError`, which killed the process | Broker restarted → worker `Exited (1)` → lag grew, nobody consuming | Catch `CommitFailedError`, log, keep consuming (the message is redelivered, a duplicate by design); `restart: unless-stopped`. `test_rejected_commit_after_rebalance_does_not_crash_the_loop` |
| 3 | **Spec flaw: "processing → skip".** Read literally (skip *and commit*), a copy finding another worker's lease would commit while that worker might be dead, and **the event would be lost forever** | Found while designing the crash case for the lease | `IN_PROGRESS` = wait and re-check; commit only on a final outcome. `test_in_progress_takes_over_after_lease_expires` |
| 5 | **Crash-loop gap.** Day 5's rule "unclassified error → stop without commit" is right for a bug a deploy fixes. But a message that crashes the worker *every* time is redelivered forever and blocks its partition | Analysis of the Day 5 decision table; reproduced on Day 6 with an `order_ref` longer than the column (SQLSTATE 22001) | Delivery counter in Redis + `CrashLoop` DLQ after `MAX_DELIVERIES` + in-process supervisor. `test_event_that_always_crashes_the_worker_is_dead_lettered_as_crash_loop` |
| 6 | **Kafka producer created outside the event loop.** `KafkaQueue` built its `AIOKafkaProducer` in `__init__`. It worked under uvicorn by luck (the factory runs inside its loop) and failed under `TestClient` | `RuntimeError: The object should be created within an async function` in the first real-Kafka API test | Create aiokafka clients in `start()`. `test_rejected_webhooks_never_reach_kafka_and_stats_reads_real_sources` |

And on the final polish day, the fresh-clone check found two more:

* **The default Postgres host port collided with a local Postgres.** On Windows, Docker
  reported `5432` as published while the native Postgres kept answering on it, so
  host-side tools silently reached the *wrong* database. Default is now **55432**, and
  the simulation has a preflight that fails in about a second, before sending anything.
* **`docker compose down` wiped Kafka**, including every DLQ message, because Redpanda
  had no volume. It now has one, so the DLQ and consumer offsets survive restarts.

Recording the narrated demo found one more:

* **The main topic had silently shrunk to 1 partition**, so `--scale worker=3` did
  nothing: one worker processed all 7,030 events of a 10,000-event run (Prometheus, per
  instance) and the drain took 81 s instead of ~9 s. Cause: Redpanda's dev mode
  auto-creates topics. When the broker restarted on its new, empty volume, the
  already-connected API/worker re-created `payment-events` with the default 1 partition
  before `redpanda-init` ran, and the init job skipped it because it already existed.
  Fix: `redpanda-init` turns auto-creation off and *adds* missing partitions to an
  existing topic. The recorder now waits until the consumer group shows N members owning
  the partitions before it records.

---

## Known limitations & next steps

**Limitations (honest list)**

* **Single-node infrastructure.** One Redpanda broker (replication factor 1), one Postgres,
  one Redis. `acks=all` means "all in-sync replicas", and with one replica that is one
  disk.
* **Scaling is capped at 3 workers** by the topic's 3 partitions. More throughput needs more
  partitions, and repartitioning changes the key → partition mapping (do it with an empty
  topic or accept a reordering window).
* **Redis has no persistence.** That's fine for correctness (the DB decides), but the
  `dead` markers live only in Redis. After a Redis restart, a *replayed* dead event would
  be dead-lettered again instead of skipped. The DLQ itself is durable.
* **The exactly-once guarantee covers our database only.** A real system that also calls
  out (emails, ledger, the PSP) needs an **outbox** table written in the same transaction,
  plus idempotency keys on those calls.
* **No DLQ replay tool.** `scripts/read_dlq.py` inspects the DLQ, but re-publishing after a
  fix is manual.
* **No webhook timestamp / replay window.** A captured, signed webhook can be re-sent. It
  becomes a duplicate (no effect), but an unbounded replay window isn't best practice.
* **`/metrics` and `/stats` are unauthenticated**, and Prometheus has no alert rules and no
  dashboard yet.
* **The task runner (`tasks.ps1`) is PowerShell-first.** The underlying `docker compose` /
  `python` commands work anywhere (CI runs them on Linux).
* **Laptop benchmarks.** The simulation proves correctness under duplicates and
  concurrency. Its throughput numbers are not production capacity.

**Next steps**

1. Transactional outbox for downstream side effects.
2. DLQ replay script (re-publish selected dead letters after a fix).
3. Grafana dashboard + alert rules: lag, `dlq_total`, `worker_crashes_total`,
   `redis_unavailable_total`, p99.
4. Dead-letter records in Postgres (so `dead` survives Redis), webhook timestamp
   tolerance, more partitions.

---

## How to run

**Prerequisites:** Docker Desktop, Python 3.12+ (the venv is created with `py`), PowerShell
(Windows). On macOS/Linux use the equivalent `docker compose` / `python` commands shown in
`tasks.ps1`.

```powershell
git clone https://github.com/Vnagi08/idempotent-payment-processor.git
cd idempotent-payment-processor

.\tasks.ps1 install      # .venv + project + dev tools; creates .env from .env.example
# edit .env: set WEBHOOK_SECRET to a long random string

.\tasks.ps1 up           # build + start postgres, redis, redpanda, migrate, api, worker, prometheus
Invoke-RestMethod http://127.0.0.1:8000/health
.\scripts\send_webhook.ps1                     # signed webhook -> 202
.\scripts\send_webhook.ps1 -BadSignature       # -> 401
Invoke-RestMethod http://127.0.0.1:8000/stats

.\tasks.ps1 simulate --events 2000             # quick end-to-end check -> PASS
.\tasks.ps1 simulate                           # the full 10,000-event run
docker compose up -d --scale worker=3 --wait   # then simulate again

.\tasks.ps1 logs worker                        # JSON log lines
.\.venv\Scripts\python scripts\read_dlq.py     # inspect the dead-letter queue
.\tasks.ps1 down                               # stop (data kept; `docker compose down -v` wipes it)
```

**Ports** (all configurable in `.env`): API `8000`, Postgres **`55432`**, Redis `6379`,
Kafka `19092`, Prometheus `9090`.

> **`POSTGRES_PORT` note:** the compose Postgres is published on **55432**, not 5432, so it
> can't collide with a Postgres already installed on your machine. On Windows a collision
> is *silent*: Docker reports the port as published while the local Postgres keeps
> answering, and host tools reach the wrong database. If you change `POSTGRES_PORT`,
> change the port in `DATABASE_URL` too. The simulation's preflight catches a mismatch
> before sending anything.

**Tests:**

```powershell
.\tasks.ps1 lint                                   # ruff check + format check + mypy --strict
.\tasks.ps1 test                                   # all 218 (integration needs Docker running)
.\.venv\Scripts\python -m pytest -m "not integration"  # unit only, no Docker
```

Key settings (`.env.example` documents all of them): `IDEMPOTENCY_LEASE_TTL_SECONDS` (30),
`IDEMPOTENCY_DONE_TTL_SECONDS` (7 days), `RETRY_MAX_ATTEMPTS` (8), `RETRY_BASE_DELAY_SECONDS`
(0.5), `RETRY_MAX_DELAY_SECONDS` (15), `MAX_DELIVERIES` (5), `LOG_FORMAT` (json/text).

---

## Project structure

```
src/
  domain/                 Money, Order, PaymentEvent, Refund; business rules (no I/O)
  application/
    use_cases/            IngestWebhook, ProcessPaymentEvent, HandleEventMessage, GetStats
    ports.py              EventQueue, IdempotencyStore, DeliveryCounter, DeadLetterQueue, UnitOfWork, …
    errors.py             TransientError / PermanentError / CrashLoopError / RetriesExhaustedError
    retry.py              RetryPolicy (exponential backoff, full jitter) + Retrier
    observability.py      log_context / annotate (contextvars) + Metrics port
  infrastructure/
    db/                   SQLAlchemy models, repositories, unit of work, error mapping, stats
    idempotency/          Redis lease store (SET NX EX, Lua compare-and-delete), delivery counter
    messaging/            Kafka producer, DLQ producer, DLQ count, codec
    config.py             typed settings from env (pydantic-settings)
    logging_config.py     JSON / text log formatters
    metrics.py            Prometheus adapter
  interfaces/
    api/                  FastAPI app: webhook, /health, /metrics, /stats; HMAC; schemas
    worker/               consume loop, manual commits, supervisor; python -m interfaces.worker
migrations/               Alembic (processed_events, orders, refunds)
tests/unit/               fast tests with in-memory fakes (tests/fakes.py)
tests/integration/        real Postgres / Redis / Redpanda via testcontainers
scripts/                  simulate_duplicates.py, read_dlq.py, send_webhook.ps1, send_burst.py
observability/            prometheus.yml
docs/learning/            day-by-day notes + glossary
```

---

## Learning notes

The project was built in seven daily phases. Each day's notes cover what was built, key
concepts with examples from this code, design decisions and rejected alternatives,
Mermaid diagrams, common mistakes, and real output: **[docs/learning/](docs/learning/README.md)**.
There is also a **[glossary](docs/learning/glossary.md)** of every term introduced.

## License

[MIT](LICENSE)
