# Day 6 — Observability, failure hardening, and the 10,000-event simulation

Days 1–5 built a pipeline that is *correct*: each event's effect happens exactly once,
through duplicates, crashes and outages. Today was about two things:

* **Closing the last failure gaps.** Events that crash the worker forever (crash loops),
  and Redis being down altogether (degraded mode).
* **Seeing what the system does.** Structured logs, Prometheus metrics and `GET /stats`.
  Then a simulation that throws 10,000 webhooks with 30% duplicates at the real stack and
  checks the numbers add up.

---

## 1. What we built

| File | One line |
|---|---|
| `src/application/observability.py` | `log_context()` / `annotate()` (contextvars), the `Metrics` port and `NullMetrics` |
| `src/infrastructure/logging_config.py` | JSON (or text) log formatter. Every line carries the context fields automatically |
| `src/infrastructure/metrics.py` | `PrometheusMetrics`: the `Metrics` port backed by `prometheus_client` (8 series) |
| `src/application/errors.py` | + `CrashLoopError(PermanentError)` with `error_type = "CrashLoop"`, and `error_type_of()` |
| `src/application/ports.py` | + `DeliveryCounter` port; `TableCounts`, `TableCounter`, `DeadLetterCount`, `StatsUnavailableError` |
| `src/infrastructure/idempotency/redis_delivery_counter.py` | `deliveries:{event_id}`: INCR+EXPIRE in one MULTI; "forgive" = DECR-if-positive (Lua) |
| `src/application/use_cases/process_payment_event.py` | Degraded mode: if Redis fails, skip the fast path and the DB decides. `mark_done` failing is a warning |
| `src/application/use_cases/handle_event_message.py` | Crash-loop guard; outcome timing; metrics for processed / DLQ / retries |
| `src/interfaces/worker/consumer.py` | `run_supervised()`: restarts the worker in-process after a crash (backoff); one outcome log line per message |
| `src/interfaces/worker/__main__.py` | Starts the metrics HTTP server on `:9100`, then runs the supervisor |
| `src/application/use_cases/get_stats.py` | `GetStats`: durable counts from Postgres and the DLQ topic, both queried concurrently |
| `src/infrastructure/db/stats.py` | `SqlTableCounts`: three `COUNT(*)` subqueries in one statement, so one snapshot |
| `src/infrastructure/messaging/kafka_dlq_count.py` | DLQ total = Σ (end offset − beginning offset); never auto-creates the topic |
| `src/interfaces/api/app.py` | Request-id middleware + one access line, `GET /metrics`, `GET /stats` |
| `src/infrastructure/messaging/kafka_queue.py` | Producer now created in `start()`, inside the running event loop |
| `observability/prometheus.yml` | Scrapes `api:8000` and every `worker` replica (Docker DNS discovery, port 9100) |
| `docker-compose.yml` | + `prometheus` service; worker `expose: 9100`; API gets `DATABASE_URL` for `/stats` |
| `scripts/simulate_duplicates.py` | 10k signed webhooks, ~30% duplicates, bursts, rule violations. Waits for drain, prints a PASS/FAIL report |
| `tasks.ps1` | + `simulate` task (extra args pass through) |
| Tests | `test_crash_loop_guard`, `test_degraded_mode`, `test_metrics`, `test_stats_endpoint`, `test_structured_logging` (unit). `test_crash_loop`, `test_redis_down`, `test_api_kafka` (integration) |

---

## 2. Key concepts

### 2.1 Crash loops and poison pills

Day 5 sorted failures into three classes:

* **Transient** → retry.
* **Permanent** → dead-letter.
* **Unclassified** (a bug) → stop **without committing**, so the message is redelivered.

That third rule is right for a bug that a deploy will fix. But some messages crash the
worker *every time*: a **poison pill**. Then the worker loops forever:

```
deliver offset 41 -> crash -> restart -> deliver offset 41 -> crash -> restart -> ...
```

This is a **crash loop**. Offsets are cumulative, so nothing after offset 41 on that
partition is ever processed (head-of-line blocking, Day 5 §2.3). The other partitions
keep going, which makes this easy to miss.

**Our poison pill** (in `tests/integration/test_crash_loop.py`): a payment whose `order_ref`
is 300 characters long.
* It decodes fine, because the codec doesn't know column sizes.
* Postgres then rejects it: `VARCHAR(255)`, SQLSTATE `22001` (string data right truncation).
* That is neither transient (not `08`/`53`/`57P`…) nor a business rule, so it is unclassified.

**The guard:** count deliveries *outside* the worker, because the worker's memory dies with
it. Redis key `deliveries:{event_id}`:

```mermaid
flowchart TD
    A[message decoded] --> B["INCR deliveries:{event_id}<br/>(+ EXPIRE 1 day, same MULTI)"]
    B -->|Redis down| P[process normally<br/>guard skipped, warning]
    B -->|count > MAX_DELIVERIES| D["DLQ error_type=CrashLoop<br/>attempts = count - 1"]
    D --> M[mark dead] --> R[DEL counter] --> C[commit offset]
    B -->|count <= MAX_DELIVERIES| P
    P -->|final outcome<br/>processed / duplicate / dead-lettered| R
    P -->|RetriesExhaustedError<br/>dependency still down| F[DECR counter<br/>not the event's fault] --> X[raise, no commit]
    P -->|unclassified exception| K[counter stays<br/>= this delivery crashed] --> X
```

With `MAX_DELIVERIES=3`, deliveries 1, 2 and 3 crash. Delivery 4 sees the count is 4 > 3,
publishes to the DLQ, marks the event dead and commits. The next message on the partition
then runs. That is exactly what `test_event_that_always_crashes_the_worker_is_dead_lettered_as_crash_loop`
asserts:
* `worker_crashes_total == 3`
* one DLQ message with `error_type=CrashLoop` and `attempts=3`
* the next event processed and offset 2 committed
* `idem:{id} == "dead"`, and the counter key deleted

Why each branch:
* **Reset on every final outcome**, not just on success: the count measures "deliveries
  that ended without an outcome". A later copy of the same event starts from zero.
* **Forgive on `RetriesExhaustedError`**: a 10-minute Postgres outage would otherwise
  turn every event in flight into a "poison pill" after five restarts.
  `test_retries_exhausted_does_not_count_against_the_event`.
* **Copies don't add up**: every copy of an event has the same key, so the same partition
  and the same consumer, processed one after another. Each copy finishes (and resets)
  before the next starts. `test_duplicates_of_a_processed_event_never_build_up_a_count`.
* **Release the lease on a crash** (new today). `ProcessPaymentEvent` now gives the lease
  back on any exception except a business-rule violation, whose lease is kept until it is
  marked dead. Otherwise each redelivery after a crash would first wait out the 30 s lease
  TTL. Real process death (OOM kill) runs no cleanup; then the TTL still frees it.

**The supervisor.** In Day 5 an unclassified exception ended the process and Docker's
`restart: unless-stopped` brought it back. `run_supervised()` now restarts `run_worker`
*in the same process*:
* backoff 0.5 s · 2ⁿ, capped at 30 s
* reset after a healthy run of 60 s or more
* `worker_crashes_total` counted, and the metrics server keeps running across restarts

Docker's restart policy stays as the net for deaths Python can't catch.

### 2.2 Degraded mode when Redis is down

Redis was never the source of truth: `UNIQUE(event_id)` in Postgres is (Day 4). Redis only
lets most duplicates stop *before* touching the database. So if Redis is unreachable, the
right move is to **skip the fast path**, not to stop processing:

| Redis call fails | Before today | Now |
|---|---|---|
| `try_acquire` / `get_status` | `IdempotencyStoreError`, a transient error, so retried with backoff (up to 8 attempts, ~4 min), then the worker stopped | warning + `redis_unavailable_total{operation}`; the DB transaction runs **without a lease** |
| `mark_done` (after the DB commit) | raised → retried → the retry found a DB duplicate | warning; outcome returned; lease released if possible |
| `release` | warning (unchanged) | warning |
| delivery counter | — | warning; crash-loop guard skipped for that delivery |

Why it is still exactly once: concurrent copies all try to `INSERT INTO processed_events`.
The UNIQUE constraint lets exactly one transaction commit, and the others get
`DuplicateEventError` → `DUPLICATE`. `test_redis_down_sequential_and_concurrent_copies_apply_once`
runs this against a real Postgres, with the Redis client pointed at a closed port:
* 5 sequential deliveries, then 10 concurrent copies
* exactly 1 order, 0 retries, 0 DLQ, all offsets committed
* 15 "degraded mode" warnings

What we lose in degraded mode: every duplicate now costs a DB transaction (an INSERT that
fails) instead of a ~1 ms Redis GET. Also, concurrent copies all reach the database. That
is a load problem, not a correctness problem. `redis_unavailable_total` is the series to
alert on.

> Rejected: *fail closed* (stop processing while Redis is down). It turns a cache outage
> into a full outage, for no correctness gain.

### 2.3 Structured logging and correlation IDs

A log line is **structured** when it is data (a JSON object) rather than a sentence. Then
you can filter and aggregate it: `outcome="dead_lettered" AND partition=1`. A **correlation
ID** is a field that every line about the same unit of work shares. For us that is
`event_id` (plus `topic/partition/offset`) in the worker, and `request_id` in the API.

Passing these fields to every `logger.info(...)` by hand doesn't scale and gets forgotten.
We use **contextvars** instead:

* `interfaces` opens the context: `with log_context(topic=…, partition=…, offset=…):` for
  each message, and `log_context(request_id=…, method=…, path=…)` for each request.
* Inner layers add what they learn: `annotate(event_id=…)`, `annotate(attempt=n)`,
  `annotate(duplicate_layer="redis")`, `annotate(error_type=…)`.
* The formatter (`JsonFormatter`) merges the current context into **every** record, even
  records from code that knows nothing about it.
* A `ContextVar` is per asyncio task. Concurrent messages or requests never see each
  other's fields (`test_concurrent_tasks_never_see_each_others_fields`).

**One line per outcome.** The worker writes exactly one INFO/WARNING line per message, with
an `outcome` field, and the API writes one "request handled" line per request.
Intermediate steps are DEBUG. Real lines from today's simulation:

```json
{"ts": "2026-12-24T13:41:48.200+00:00", "level": "INFO", "logger": "payment_events.worker", "message": "event processed", "topic": "payment-events", "partition": 1, "offset": 6683, "event_id": "evt_sim_3641c0_6974", "delivery": 1, "attempt": 1, "duration_ms": 12.22, "outcome": "processed"}
{"ts": "2026-12-24T13:41:48.203+00:00", "level": "INFO", "logger": "payment_events.worker", "message": "duplicate skipped", "topic": "payment-events", "partition": 1, "offset": 6684, "event_id": "evt_sim_3641c0_6968", "delivery": 1, "attempt": 1, "duplicate_layer": "redis", "duration_ms": 1.17, "outcome": "duplicate"}
{"ts": "2026-12-24T13:41:47.238+00:00", "level": "WARNING", "logger": "payment_events.worker", "message": "moved to dead-letter queue", "topic": "payment-events", "partition": 1, "offset": 6539, "event_id": "evt_sim_3641c0_dup_pay_0", "delivery": 1, "attempt": 1, "dlq_partition": 0, "dlq_offset": 47, "error_type": "BusinessRuleViolationError", "error_message": "InvalidOrderStateError: order ord_sim_3641c0_5935 cannot be paid from status paid", "attempts": 1, "duration_ms": 7.29, "outcome": "dead_lettered"}
{"ts": "2026-12-24T13:42:02.803+00:00", "level": "INFO", "logger": "payment_events.api", "message": "request handled", "request_id": "dde46a0bad144cec8ddf2715eb992c84", "method": "GET", "path": "/stats", "status": 200, "duration_ms": 6.22}
```

Look at the dead-letter line. Without opening Kafka you can see which message (partition
1, offset 6539), where it went (DLQ offset 47), why, and how long it took. The
`X-Request-ID` header is echoed back and accepted from callers, so a provider's or
gateway's id flows through.

### 2.4 The four golden signals

Google's SRE book: if you can measure only four things about a service, measure these.

| Signal | Question | Our series |
|---|---|---|
| **Latency** | How long does it take? | `processing_seconds{outcome}` histogram (worker). The simulation's end-to-end latency (202 → committed) |
| **Traffic** | How much demand? | `rate(events_received_total[1m])` (API), `rate(events_processed_total[1m])` (worker) |
| **Errors** | How much fails? | `events_received_total{result!="accepted"}`, `dlq_total{error_type}`, `retries_total`, `worker_crashes_total`, `redis_unavailable_total` |
| **Saturation** | How full is it? | Consumer **lag** (committed vs end offsets). The simulation prints it while waiting |

Latency of *successful* and *failed* work should be separated: a fast failure can make the
average look great. That is why the histogram has an `outcome` label (`processed`,
`duplicate`, `dead_lettered`, `failed`).

For a queue-based system, **lag is the saturation signal that matters most**. Today's
1-worker run shows why: worker latency was a steady ~11 ms while lag climbed to 7,500,
and end-to-end latency reached 70 s. The worker never looked busy per message. It just
couldn't keep up.

### 2.5 Counter vs gauge vs histogram

| Type | Behaviour | Use for | Ours |
|---|---|---|---|
| **Counter** | Only goes up (resets to 0 on restart) | Things that happen: requests, errors, retries | all `*_total` series |
| **Gauge** | Goes up and down | Current state: queue depth, connections in use, temperature | none on purpose (lag comes from Kafka offsets, not from a gauge we'd have to keep in sync) |
| **Histogram** | Counts observations into buckets (`le` = "less or equal") + `_sum` + `_count` | Distributions: latency, sizes | `processing_seconds` |

* **Never read a counter's raw value.** Use `rate()` or `increase()` over a window.
  Prometheus handles the reset to 0 when a process restarts; your eyes don't. The
  simulation takes before/after deltas for the same reason.
* **Histogram vs summary.** A summary computes quantiles inside each process, and you
  can't average p99s across 3 workers. Histogram buckets *add up* across replicas, so
  `histogram_quantile(0.99, sum by (le) (rate(processing_seconds_bucket[5m])))` is the
  true fleet-wide p99. That's why we chose a histogram.
* **Buckets limit precision.** Inside a bucket Prometheus interpolates linearly. In run 1,
  p95 = 23.6 ms and p99 = 24.8 ms both fall in the 10–25 ms bucket. The true values are
  "somewhere between 10 and 25", so pick bucket bounds near the latencies you care about
  (we have 2 ms … 30 s).
* **Label cardinality.** Every label value is a separate time series. `error_type` has
  ~5 values: fine. `event_id` as a label would create millions of series and take
  Prometheus down. Ids belong in logs, not in metric labels.

### 2.6 Why p99 matters more than the average

From run 1 (1 worker), end-to-end latency per event: **mean 39.3 s, p50 42.2 s, p99 70.2 s**.

* The mean hides the tail. If p99 is 70 s, 1 event in 100 took over a minute. At 10,000
  events, that is 100 customers whose "payment confirmed" page spun for a minute.
* Tails compound. A page that makes 10 calls, each with p99 = 1 s, hits at least one slow
  call with probability 1 − 0.99¹⁰ ≈ 10%.
* Tails show saturation first. The p50 looks okay-ish until the queue starts growing; the
  p99 has already moved.
* The average can be gamed by the fast path. 3,000 duplicates skipped in ~1 ms each pull
  the average down while saying nothing about real work. That's why we separate by
  `outcome`.

### 2.7 How to read the simulation results

```
sent / API statuses          traffic in; all 202 = the API never refused (no 503s, no 401/422)
unique / valid / violations  what SHOULD happen: 6,975 orders, 25 DLQ
duplicate copies (bursts)    how hard we pushed idempotency (986 copies in flight with their original)
drained in                   saturation: how far behind the workers were when sending stopped
processed                    from Prometheus: must equal valid payments
duplicates skipped by redis  copies stopped at the fast path (cheap)
duplicates skipped by db     copies only the UNIQUE constraint caught (should be rare)
retries / crashes            should be 0 on a healthy run; anything else, read the logs
DLQ (metric) vs (/stats)     two independent sources (counter vs topic offsets) must agree
orders / processed_events    the truth, read from Postgres: THE pass criterion
p50/p95/p99 worker           time inside the worker per message (histogram, per bucket precision)
p50/p95/p99 end-to-end       202 accepted -> committed: includes queueing; what a customer feels
```

Why "by db" is **0**: every copy of an event has the same key, so the same partition, so it
is processed one after another by one consumer. By the time a copy is read, Redis already
says `done`. The DB layer only catches duplicates when Redis forgot them, for example:
* the done marker expired or was flushed
* the worker crashed between the commit and `mark_done`
* Redis was down (degraded mode)
* a rebalance happened mid-event

Each of these has its own test (§2.8).

Why violations are deterministic *in count*: the violation (a second payment for order
*X*) has a different `event_id` from the original, so it can land on another partition and
be processed **before** the original. Then the violation creates the order and the
original is dead-lettered. Either way there is 1 order and 1 DLQ entry per pair, which is
why PASS compares counts, not which event won.

### 2.8 Failure scenarios across Days 2–6: behaviour and the test that proves it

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
| 18 | **Day 6:** an event crashes the worker on every delivery | After `MAX_DELIVERIES` → DLQ `CrashLoop` → commit → next event | `test_poison_pill_is_dead_lettered_as_crash_loop_after_max_deliveries`, `test_event_that_always_crashes_the_worker_is_dead_lettered_as_crash_loop` |
| 19 | **Day 6:** an outage shouldn't count as a crash | `RetriesExhaustedError` forgives the delivery | `test_retries_exhausted_does_not_count_against_the_event` |
| 20 | **Day 6:** Redis down entirely | Degraded mode: skip the fast path, DB decides; still exactly once | `test_try_acquire_down_processes_through_the_database`, `test_get_status_down_falls_back_to_the_database_duplicate_check`, `test_redis_fully_down_concurrent_copies_still_apply_once`, `test_redis_down_sequential_and_concurrent_copies_apply_once`, `test_redis_down_is_not_retried_the_database_decides` |
| 21 | **Day 6:** Redis fails right after the DB commit | Warning; outcome stands; lease released | `test_mark_done_down_is_a_warning_not_a_failure`, `test_mark_done_failing_after_commit_releases_lease_then_db_detects_duplicate` |
| 22 | **Day 6:** delivery counter (Redis) down | Guard skipped for that delivery, message processed | `test_counter_unavailable_skips_the_guard_not_the_message` |
| 23 | **Day 6:** `/stats` source down | 503 + `Retry-After` | `test_stats_source_down_is_503_with_retry_after` |
| 24 | **Day 6:** 10,000 webhooks, 30% duplicates, bursts, 25 violations, 1 and 3 workers | 6,975 orders, 25 DLQ, 3,000 skipped | `scripts/simulate_duplicates.py` (§6) |

---

## 3. Design decisions (and rejected alternatives)

| Decision | Why | Rejected |
|---|---|---|
| Delivery count in **Redis** | Survives the crash it is counting; shared by all replicas | In-memory count (dies with the process); Kafka headers (records are immutable, so a redelivery has the same headers) |
| `> MAX_DELIVERIES`, checked **before** processing | The (N+1)th delivery parks the event without running it again | Check after a crash (impossible: we're dead); `try/except BaseException` around everything (can't catch OOM or segfault) |
| Forgive on `RetriesExhaustedError` | An outage is not the event's fault | Count everything (an outage DLQs healthy events) |
| In-process supervisor + Docker restart | Fast restarts, a metrics server that keeps running, counted crashes; Docker for hard deaths | Docker only (each restart = a new process, so the crash counter resets to 0 and metrics have gaps) |
| Degraded mode = skip Redis, keep processing | The DB guarantees once; a cache outage shouldn't become a full outage | Fail closed (stop); retry Redis for minutes first (the Day 5 behaviour) |
| Context via `contextvars` | Automatic, async-safe, no parameter threading | Passing a logger/`extra` everywhere; `LoggerAdapter` per message (doesn't reach library code) |
| One outcome line per message/request | Easy to count and alert on; intermediate noise at DEBUG | A log line per step (5–10 lines per event × 10k events) |
| `Metrics` port in application + Prometheus adapter | Use cases stay framework-free and testable (`NullMetrics`, private registries in tests) | Importing `prometheus_client` in use cases (breaks the dependency rule) |
| Histogram (not summary) | Buckets add up across worker replicas | Summary (per-process quantiles can't be combined) |
| Worker metrics: `expose: 9100` + DNS service discovery | `--scale worker=3` works; Prometheus finds every replica | Host port mapping (conflicts when scaling); static target list |
| `/stats` from Postgres + topic offsets | Durable truth; survives restarts; independent of Prometheus | Prometheus counters (reset on restart, per replica, can be wrong) |
| DLQ count = end − beginning offsets | O(partitions), reads no messages | Consuming the topic to count it |
| aiokafka clients created in `start()` | They bind to the running event loop | Creating them in `__init__` (worked under uvicorn by luck, broke under TestClient) |

---

## 4. Common mistakes (and how this code avoids them)

1. **Counting crashes in memory.** The counter dies with the process it is counting. Ours lives in Redis.
2. **Counting outages as crashes.** After a long DB outage every in-flight event would be "poison". We forgive `RetriesExhaustedError`.
3. **Treating a cache as a source of truth.** If Redis being down stopped processing, the cache would be load-bearing. Here it's an optimisation; the DB constraint is the guarantee.
4. **Reading raw counter values.** They reset on restart. Use `rate()`/`increase()` or before/after deltas.
5. **High-cardinality labels.** `event_id` in a label = millions of time series. Ids go in logs.
6. **Averaging percentiles.** Neither `avg(p99)` across replicas nor across time windows is a p99. Aggregate histogram buckets, then take the quantile.
7. **Only watching the average.** Run 1's average hid a 70 s tail, and the per-message worker time hid a growing backlog. Watch p99 and lag.
8. **Logging prose.** `"processed evt_1 on p1"` can't be filtered reliably. Log fields.
9. **Forgetting context in concurrent code.** A global "current event id" would mix up concurrent messages. `ContextVar` is per task.
10. **Creating asyncio-bound clients outside the loop.** aiokafka objects belong to the loop they were created in. Create them in `start()`.
11. **Auto-creating topics from a read.** `describe_topics` on a missing topic creates it on dev brokers. `list_topics` first (the `/stats` integration test asserts the DLQ topic is *not* created).

---

## 5. Run and verify

```powershell
# Gate: lint + types + unit + integration (integration needs Docker running)
.\tasks.ps1 lint
.\tasks.ps1 test

# Only today's failure tests
.\.venv\Scripts\python -m pytest tests\unit\test_crash_loop_guard.py tests\unit\test_degraded_mode.py tests\unit\test_metrics.py -q
.\.venv\Scripts\python -m pytest tests\integration\test_crash_loop.py tests\integration\test_redis_down.py tests\integration\test_api_kafka.py -q

# Stack with today's code (adds Prometheus)
.\tasks.ps1 up
Invoke-RestMethod http://127.0.0.1:8000/stats                 # durable counts
(Invoke-WebRequest http://127.0.0.1:8000/metrics).Content     # API metrics
# Prometheus UI: http://localhost:9090  -> Status > Targets: api + worker(s) UP
# Example queries:
#   sum(rate(events_processed_total[1m]))
#   sum by (layer) (duplicates_skipped_total)
#   histogram_quantile(0.99, sum by (le) (rate(processing_seconds_bucket{outcome="processed"}[5m])))

# Logs: one JSON line per outcome
.\tasks.ps1 logs worker

# The simulation (1 worker), then with 3
.\tasks.ps1 simulate
docker compose up -d --scale worker=3 --wait
.\tasks.ps1 simulate
docker compose up -d --scale worker=1          # back to one
.\tasks.ps1 simulate --events 2000 --concurrency 32 --seed 42   # smaller / reproducible
```

---

## 6. What actually happened when we ran it (24 Dec, real output)

### 6.1 One worker

```
plan sim_8241be (seed 1583808301): 10,000 webhooks, 7,000 unique, 25 violations
  ... waiting for the worker: lag=7,532 (5s) ... lag=310 (67s)
----------------------------------------------------------------
 simulation sim_8241be
----------------------------------------------------------------
 sent                    10,000   (344 req/s, 29.1s)
   API statuses        {202: 10000}  (503 retries: 0)
 unique events            7,000
   valid payments         6,975
   rule violations           25   (2nd payment for an order)
 duplicate copies         3,000   (986 sent in concurrent bursts)
 drained in                70.2s after the last send
----------------------------------------------------------------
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
----------------------------------------------------------------
 DLQ (GET /stats)            25   (new messages in the DLQ topic)
 orders in DB             6,975
 processed_events rows    6,975
 end-to-end latency, 202 accepted -> committed in Postgres (per unique event):
   p50 42,249.9 ms   p95 70,104.4 ms   p99 70,233.6 ms   mean 39,282.3 ms   max 70,267.0 ms
   (clock offset Postgres - host corrected: +1.9 ms)
----------------------------------------------------------------
 consistency checks:
   ok        every webhook got 202
   ok        orders == valid payments
   ok        processed_events rows == valid payments
   ok        DLQ delta == violations
   ok        processed metric == valid payments
   ok        skipped == sent - unique
----------------------------------------------------------------
 PASS: orders 6,975 == unique valid payments 6,975
----------------------------------------------------------------
```

### 6.2 Three workers (`docker compose up -d --scale worker=3`)

```
plan sim_3641c0 (seed 996557313): 10,000 webhooks, 7,000 unique, 25 violations
  ... waiting for the worker: lag=751 (5s)
----------------------------------------------------------------
 simulation sim_3641c0
----------------------------------------------------------------
 sent                    10,000   (256 req/s, 39.1s)
   API statuses        {202: 10000}  (503 retries: 0)
 unique events            7,000
   valid payments         6,975
   rule violations           25   (2nd payment for an order)
 duplicate copies         3,000   (986 sent in concurrent bursts)
 drained in                 8.9s after the last send
----------------------------------------------------------------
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
----------------------------------------------------------------
 DLQ (GET /stats)            25   (new messages in the DLQ topic)
 orders in DB             6,975
 processed_events rows    6,975
 end-to-end latency, 202 accepted -> committed in Postgres (per unique event):
   p50 6,975.1 ms   p95 10,854.5 ms   p99 11,467.6 ms   mean 6,150.6 ms   max 11,537.4 ms
   (clock offset Postgres - host corrected: +0.6 ms)
----------------------------------------------------------------
 consistency checks:
   ok        every webhook got 202
   ok        orders == valid payments
   ok        processed_events rows == valid payments
   ok        DLQ delta == violations
   ok        processed metric == valid payments
   ok        skipped == sent - unique
----------------------------------------------------------------
 PASS: orders 6,975 == unique valid payments 6,975
----------------------------------------------------------------
```

### 6.3 Reading the two runs side by side

| | 1 worker | 3 workers |
|---|---|---|
| Correctness | PASS (6,975 orders, 25 DLQ, 3,000 skipped) | PASS (identical counts) |
| Drain after the last send | 70.2 s | 8.9 s |
| End-to-end p50 / p99 | 42.2 s / 70.2 s | 7.0 s / 11.5 s |
| Worker p50 / p99 per message | 10.6 / 24.8 ms | 16.7 / 31.6 ms |
| API intake | 344 req/s | 256 req/s |

* **Correctness doesn't depend on scale.** Same counts, and still 0 DB-layer duplicates:
  copies of an event always go to the same partition.
* **One worker is saturated.** ~100 messages/s in, roughly a third of what the API took
  in, so lag grew to ~7,500 and the end-to-end tail went to 70 s. Per-message latency
  didn't show it at all; lag did.
* **Three workers = three partitions busy.** Throughput roughly tripled and the backlog
  nearly vanished. A 4th worker would sit idle: the topic has 3 partitions, and a
  partition is consumed by one group member at a time.
* **Per-message latency went *up* with more workers** (p50 10.6 → 16.7 ms). Three
  workers now share one Postgres and one Redis, so each statement waits a little.
  Scaling moves the bottleneck; here it moved towards the database.
* **The API got slower in run 2** (344 → 256 req/s). Everything runs on one laptop: the
  simulator's 64 threads, uvicorn and three workers compete for the same CPUs inside
  Docker's VM. Don't read absolute numbers from a laptop as production capacity; read
  the *shape*.
* The end-to-end numbers are corrected for the Postgres container's clock (measured
  offset +1.9 ms / +0.6 ms). Without that correction, a few ms or seconds of clock drift
  would distort the latencies.

### 6.4 Integration tests added today (all green, real containers)

```
tests/integration/test_crash_loop.py    poison pill (order_ref 300 chars): 3 crashes, then DLQ CrashLoop, next event processed (~11 s)
tests/integration/test_redis_down.py    Redis on a closed port: 5 sequential + 10 concurrent copies -> 1 order, 0 retries
tests/integration/test_api_kafka.py     401, 401, 422, 422, 202 -> only evt_123 on the topic; /stats from real sources
```

Final gate: ruff OK, mypy strict OK (42 files), **218 passed**.

### 6.5 Things that went wrong today (and the fixes)

* **aiokafka "should be created within an async function".** `KafkaQueue` built its
  producer in `__init__`. Under uvicorn, `create_app` runs inside the server's loop, so it
  worked by luck. `TestClient` calls the factory with no loop running, and it failed.
  Fix: create aiokafka clients in `start()` (`KafkaQueue`, `KafkaDeadLetterCount`).
* **Duplicate Prometheus registration (avoided up front).** `prometheus_client` refuses to
  register the same series name twice in one registry. Creating the app twice in one
  process (every API test, `uvicorn --reload`) would hit that. So `metrics_for(registry)`
  caches one `PrometheusMetrics` per registry, and tests pass a fresh `CollectorRegistry()`.
* **A literal tab in a comment** (`session.py`, from Day 5). A PowerShell edit turned
  `` `t `` (meant as a backtick before `timeout`) into a TAB. Found while reading the file
  and fixed in its own commit; a scan found no others.
* **Day 5 tests that encoded the old Redis behaviour** ("Redis down → retried") failed
  after degraded mode. That was expected. They now assert the new behaviour: no retries,
  the DB decides. The permanent-after-transient test now uses a Postgres blip instead
  (`FakeDatabase.fail_next_begins`).
* **Docker Desktop wasn't running** at the start of the day, so the first commit's gate
  skipped the integration tests. Every commit after Docker came up ran the full suite,
  integration included.
