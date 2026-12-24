# Day 5 — Retries and the dead-letter queue

**Goal of the day:** decide, for every way handling an event can fail, whether to **try again**,
**park it** in a dead-letter queue (DLQ), or **stop** — and make sure the Kafka offset is
committed only when that decision is safe.

Results, end to end (§6):
- **Second payment for an existing order:** dead-lettered after 1 attempt, with no retries and
  the error in the DLQ headers. The worker went straight on to the next event.
- **Postgres stopped for ~10 s while an event arrived:** 3 retries with jittered backoff, the lease
  released after each one, recovery on attempt 4, and **exactly 1 order**. Nothing was sent to the
  DLQ and the worker never restarted.

---

## 1. What we built

| File | One line |
|---|---|
| `src/application/errors.py` | The vocabulary: `TransientError` (retry), `PermanentError` (dead-letter), `BusinessRuleViolationError`, `RetriesExhaustedError`. |
| `src/application/retry.py` | `RetryPolicy` (pure: exponential ceilings + full jitter) and `Retrier` (retries `TransientError` only; injected `sleep`/`random`). |
| `src/application/use_cases/handle_event_message.py` | One message → outcome: decode, process under the retrier, wait out foreign leases, dead-letter permanent failures, then mark them dead. |
| `src/application/use_cases/process_payment_event.py` | Keeps a `Lease`; releases it on any transient failure; raises `BusinessRuleViolationError` instead of returning `REJECTED`; new outcome `DEAD`. |
| `src/application/ports.py` | `Lease`, `release()`, `mark_dead()`, status `dead`; `MessageSource`, `DeadLetter`, `DeadLetterQueue`; `PersistenceUnavailableError` / `DeadLetterPublishError` (transient). |
| `src/infrastructure/db/errors.py` | `is_transient_db_error()`: lost connections, timeouts, SQLSTATE 08/53/57P, 40001, 40P01, 57014. |
| `src/infrastructure/db/unit_of_work.py` | Translates transient DB failures into `PersistenceUnavailableError` at the adapter boundary; a failing rollback no longer hides the original error. |
| `src/infrastructure/db/session.py`, `config.py` | Postgres connect/command timeouts, Redis socket timeouts (fail fast → classified → retried); `RetrySettings` (`RETRY_*`); `KAFKA_DLQ_TOPIC`. |
| `src/infrastructure/idempotency/redis_store.py` | Lease value `processing:<token>`; `release` = atomic Lua compare-and-delete; `mark_dead`. |
| `src/infrastructure/messaging/codec.py` | `EventDecodeError` and `UnknownEventTypeError` are permanent. |
| `src/infrastructure/messaging/kafka_dead_letter.py` | `KafkaDeadLetterQueue`: `acks=all` producer; value = original bytes, key = event_id, error details in headers. |
| `src/interfaces/worker/consumer.py` | Thin Kafka glue: builds `MessageSource`, commits `offset+1` only after the handler returns; logs a critical line when it stops on an uncommitted message. |
| `docker-compose.yml`, `.env.example` | `redpanda-init` also creates `payment-events-dlq` (1 partition); retry/timeout env vars documented. |
| `scripts/read_dlq.py` | Prints every dead letter (headers + pretty payload) without a consumer group; `--follow`. |
| `tests/unit/test_retry_policy.py` | Backoff ceilings and cap, jitter bounds (1 000 samples), success after retries, stop at max attempts, non-transient never retried, settings bound. |
| `tests/unit/test_handle_event_message.py` | Poison / unknown type / business rule → DLQ once, never retried; dead redelivery skipped; transient DB/Redis retried with lease release; exhaustion → no DLQ; DLQ failure → nothing marked dead. |
| `tests/unit/test_worker_consumer.py` | Commit rules: poison committed after DLQ and the next message processed; **no commit when the DLQ publish fails** (nor for later messages). |
| `tests/unit/test_error_classification.py`, `test_dead_letter_headers.py`, `test_codec.py` | Which DB exceptions are transient; UoW translation; header layout; decode errors are permanent. |
| `tests/integration/test_dead_letter_flow.py` | Real `run_worker` on Redpanda + Postgres + Redis: 2 dead letters exactly once, offset 4 committed, worker carried on; restart + re-send → skipped as dead. |
| `tests/integration/test_transient_db_outage.py` | Postgres container **paused** mid-processing → real timeouts → retried → unpaused → 1 order. |
| `tests/integration/test_redis_lease.py` | Real Lua compare-and-delete: own lease released, someone else’s never; `dead` blocks acquisition. |

---

## 2. Key concepts

### 2.1 Transient vs permanent errors

The question is always: **would the same attempt, made again later, give a different result?**

| | Transient | Permanent |
|---|---|---|
| Meaning | The *world* is temporarily broken | The *event* is broken |
| Examples (ours) | Postgres stopped (`gaierror`), timeouts, SQLSTATE `08006` connection failure, `53300` too many connections, Redis connection refused, DLQ broker unreachable | Invalid JSON, unknown `type`, a second payment for a paid order, a refund for an unknown order, a refund larger than the payment |
| Our classes | `PersistenceUnavailableError`, `IdempotencyStoreError`, `DeadLetterPublishError` (all `TransientError`) | `EventDecodeError`, `UnknownEventTypeError`, `BusinessRuleViolationError` (all `PermanentError`) |
| Right reaction | Wait, try again | Don’t waste time: park it (DLQ) and move on |

A **third** category matters just as much: **unclassified** errors (a `RuntimeError`, a missing
table, a `CHECK` violation). They are bugs. We neither retry them (it won’t help) nor dead-letter
them (that would quietly bin events that are fine, just hitting a bug). The worker **stops without
committing**; after the fix, the message is redelivered and processed.

**Where the mapping happens.** Each adapter translates its own library’s exceptions, so the use
cases only ever see our classes:

```text
asyncpg / SQLAlchemy  ──► SqlAlchemyUnitOfWork.__aexit__ ──► PersistenceUnavailableError
redis-py RedisError   ──► RedisIdempotencyStore           ──► IdempotencyStoreError
aiokafka KafkaError   ──► KafkaDeadLetterQueue            ──► DeadLetterPublishError
bad bytes             ──► codec.decode_event              ──► EventDecodeError / UnknownEventTypeError
DomainError           ──► ProcessPaymentEvent             ──► BusinessRuleViolationError
```

The last line sits in a use case on purpose: a `DomainError` isn’t an infrastructure exception,
and deciding that a broken business rule is permanent is an application decision.

**Timeouts make outages classifiable.** A call that *hangs* is never classified at all, so we
added Postgres `connect_timeout` (5 s) / `command_timeout` (10 s) and Redis socket timeouts (2 s).
The paused-container test (§2.6) relies on exactly this: frozen Postgres → asyncpg timeout →
`PersistenceUnavailableError` → retry.

### 2.2 Exponential backoff with full jitter

```text
ceiling(n) = min(max_delay, base_delay * 2 ** (n - 1))    n-th retry: 0.5, 1, 2, 4, 8, 15, 15
delay(n)   = random() * ceiling(n)                        full jitter: anywhere in [0, ceiling)
```

**Why exponential?** A dependency that just failed is probably overloaded or restarting.
Retrying at a fixed fast rate hammers it while it’s weakest. Doubling the wait gives it room,
and the cap stops the wait from growing without limit.

**Why jitter?** Picture 50 workers whose database dies at 12:00:00. Without jitter they all retry
at 12:00:00.5, 12:00:01.5, 12:00:03.5 … in lock-step. Every retry is a synchronised spike, the
**thundering herd**, and when the database comes back the first thing it meets is all 50 at once
(a **retry storm**), which can knock it straight over again. Full jitter spreads each wave evenly
over `[0, ceiling)`:

```text
no jitter     ||||||                    ||||||                         ||||||
full jitter   | |  || |   | |   |  |  |   | |   ||   |  |   |     |    |   |  |
              0s                       2s                              4s
```

Why *full* jitter rather than “ceiling ± 10%”? It spreads the load the most, and the expected wait is
simply half the ceiling. AWS’s “Exponential Backoff and Jitter” article simulated the variants:
no jitter was clearly worst, and full jitter was among the best while doing the least total work.

**Bounded.** `RetrySettings` refuses any combination whose worst-case total backoff exceeds
240 s (defaults: 8 attempts → 0.5+1+2+4+8+15+15 = 45.5 s). While retrying, the worker holds
the message; if it doesn’t poll Kafka for 300 s (`max.poll.interval.ms`) it is thrown out of the
consumer group.

**Testable without sleeping.** `Retrier(policy, sleep=..., random=...)`. Tests pass a `sleep`
that records the delay and returns at once, and `random=lambda: 0.5`, so
`test_succeeds_after_transient_failures` asserts the exact sleeps `[0.25, 0.5]` in microseconds.

### 2.3 Poison messages and head-of-line blocking

A Kafka partition is an ordered log, and we commit **one offset** per partition, meaning
“everything before this is done”. So the worker can’t skip a message and come back to it later.

```text
partition 0:  [ 29 ✓ ][ 30 ☠ ][ 31 ][ 32 ][ 33 ] ...
                        ▲
                        a message that fails forever stops 31, 32, 33 … behind it
```

A **poison message** is one that can never be processed. If we retried it forever, it would block
the whole partition: **head-of-line blocking**. Our worker handles all its partitions in one
loop, so it would actually stall *everything* that worker owns. The way out is to recognise it
as permanent, move it out of the way into the DLQ, and commit past it.

The DLQ keeps the **original bytes unchanged**, plus the reason in headers, so nothing is lost.
Someone can inspect it with `read_dlq.py`, fix the cause, and replay it.

### 2.4 Why the offset commit must come after the DLQ publish

```text
1. DLQ publish (acks=all) succeeded   ← the message is safe somewhere else
2. Redis mark_dead                    ← redeliveries skip it
3. Kafka commit offset+1              ← stop redelivering it
```

This is the same rule as Day 4: **don’t claim “done” before it is true.**

| If we… | …and crash at the wrong moment | Result |
|---|---|---|
| commit, then publish to the DLQ | after the commit, before the publish | The message is in **neither** topic: **lost** |
| publish to the DLQ, then commit (ours) | after the publish, before the commit | Redelivered → `dead` marker → skipped (or, if the marker is missing, dead-lettered a second time: a duplicate dead letter, never a lost one) |
| mark dead, then publish | after marking, before the publish | Every redelivery says “dead, skip”: **lost** |

**“Don’t commit” must also mean “don’t move on.”** Offsets are cumulative: if the DLQ publish
fails and the worker simply carries on, then committing offset 32 later would silently commit 30
as well. So a failed DLQ publish (after its own retries) **raises**. That ends the consume loop and
the worker exits; Docker restarts it, and Kafka redelivers from the last committed offset.
`test_offset_not_committed_when_the_dlq_publish_fails` asserts that *nothing* is committed, not
even the healthy message after the poison one.

### 2.5 Lease release vs TTL expiry

Day 3’s lease (`SET NX EX 30`) only ever ended by expiring. That’s fine after a crash, but bad for
a retry. Without releasing:

```text
attempt 1: acquire lease → DB down → TransientError
attempt 2: try_acquire → key exists (OUR OWN lease!) → IN_PROGRESS → wait … up to 30 s
```

Each retry would wait for its own stale lease. So on any transient failure we **give the lease
back** before re-raising. In the e2e run, every failed attempt logs `lease released … released=True`
and the next attempt acquires immediately.

**But only if it’s still ours.** If attempt 1 took longer than the TTL, the lease may already have
expired and **another worker** may hold the key now. A blind `DEL` would delete *their* lease and
let a third worker in. So:

- each acquisition writes a random token: `idem:evt_1 = processing:9f2c41e0b7a3d815`, and
  `try_acquire` returns `Lease(event_id, token)`;
- `release(lease)` runs one Lua script, which Redis executes atomically:
  `if GET == "processing:<our token>" then DEL`;
- `GET` then `DEL` from Python would be check-then-act again (Day 3): our lease could expire in the
  gap between the two calls.

| | Release (on transient failure) | TTL expiry (after a crash) |
|---|---|---|
| Who | The worker that holds the lease | Redis, on its own |
| When | Immediately, before re-raising | `lease_ttl` (30 s) after the acquire |
| Needs | The token (ownership check) | Nothing; works even if the worker is dead |
| If Redis is down | Release fails → logged → the original error wins → TTL frees it later | — |

Both are needed: release keeps retries fast, and the TTL is the safety net when nobody is left
to release.

**On a permanent failure we keep the lease** until the dead letter is published, then `mark_dead`
overwrites it with `dead`. That way a concurrent copy of the same event can’t also dead-letter it
while we are publishing.

**Why “dead”, not “done”?** `done` means “the effect was applied”, and Day 4 relies on that.
Lying about it would hide the event from anyone looking at Redis. `dead` is honest, shows up as
its own outcome (`already dead-lettered, skipped`), and can be deleted deliberately when replaying
a fixed event. The trade-off: the `dead` marker lives only in Redis, with no DB row. If Redis loses
it, a redelivery is dead-lettered a **second** time. That’s a duplicate dead letter, never a lost
event, and anything reading the DLQ should de-duplicate by `event_id` + original offset.

### 2.6 The decision table: error → retry? → DLQ? → commit?

| Situation | Example | Class | Retry? | DLQ? | Redis afterwards | Offset committed? |
|---|---|---|---|---|---|---|
| Malformed payload | truncated JSON | `EventDecodeError` | No | **Yes** | — (no event_id) | Yes, after the DLQ ack |
| Unknown event type | `payment.exploded` | `UnknownEventTypeError` | No | **Yes** | — | Yes, after the DLQ ack |
| Business rule broken | second payment, over-refund, unknown order | `BusinessRuleViolationError` | No | **Yes** | `dead` | Yes, after the DLQ ack |
| Database down / slow | `gaierror`, timeout, SQLSTATE 08/53/57P | `PersistenceUnavailableError` | **Yes** | No | lease released | Yes, once an attempt succeeds |
| Redis down | connection refused, timeout | `IdempotencyStoreError` | **Yes** | No | lease (if any) expires by TTL | Yes, once an attempt succeeds |
| Transient, every attempt failed | DB down > ~45 s | `RetriesExhaustedError` | Stops | **No** | lease released | **No** → worker exits → restart → redelivery |
| DLQ publish fails | broker unreachable | `DeadLetterPublishError` | **Yes** | (it *is* the DLQ) | not marked dead | **No**, if it still fails after the retries |
| `mark_dead` fails | Redis down after the DLQ ack | logged warning | No | Already in it | none | Yes: the DLQ has it |
| Unclassified bug | `RuntimeError`, missing table | — | No | **No** | lease expires by TTL | **No** → worker exits |
| Duplicate (not an error) | Redis `done` / DB unique | outcome `DUPLICATE` | — | — | `done` | Yes |
| Dead-lettered before | Redis `dead` | outcome `ALREADY_DEAD` | — | No | `dead` | Yes |
| Someone else’s lease | `processing:<other token>` | outcome `IN_PROGRESS` | Wait (not an attempt) | No | untouched | After the final outcome |

> **Changed on Day 6:** Redis down is no longer retried. It switches to *degraded mode*: the fast path is skipped and Postgres' `UNIQUE(event_id)` decides, still exactly once. See [day6 section 2.2](day6-observability-simulation.md#22-degraded-mode-when-redis-is-down).

**Why exhausted transient errors are *not* dead-lettered:** an outage isn’t the event’s fault.
Dead-lettering would empty the main topic into the DLQ during every outage, and then each of those
healthy events would need a manual replay. Stopping without a commit leaves them in Kafka, where
they’re processed automatically once the dependency is back.

### 2.7 The decision path

```mermaid
flowchart TD
    M[message from Kafka] --> D{decode}
    D -- "EventDecodeError /<br/>UnknownEventTypeError" --> DL
    D -- ok --> A["attempt n:<br/>ProcessPaymentEvent"]
    A -- "PROCESSED / DUPLICATE /<br/>ALREADY_DEAD" --> C[commit offset+1]
    A -- IN_PROGRESS --> W["wait lease_poll<br/>(not an attempt)"] --> A
    A -- "TransientError<br/>(lease released)" --> R{"n < max_attempts?"}
    R -- yes --> B["sleep random(0, min(cap, base·2ⁿ⁻¹))"] --> A
    R -- no --> X["RetriesExhaustedError<br/>no commit · worker exits · redelivered"]
    A -- "BusinessRuleViolationError" --> DL["publish to DLQ<br/>(retried if transient)"]
    A -- unclassified bug --> X
    DL -- acked --> MD["mark dead in Redis<br/>(if event_id known)"] --> C
    DL -- still failing --> X
```

---

## 3. Design decisions (and rejected alternatives)

| Decision | Why | Rejected alternative |
|---|---|---|
| Three-way classification: transient / permanent / unclassified | Each needs a different reaction; bugs must not be retried *or* binned. | Two-way (“retry everything else”), which retries bugs uselessly; or DLQ everything else, which bins healthy events. |
| Mapping in adapters (UoW, Redis store, DLQ producer, codec) | Use cases stay free of asyncpg/redis-py details; one place per library. | Catching `OSError`/`asyncpg.*` in the use case, which breaks the dependency rule. |
| Classify DB errors by connection state, timeouts and SQLSTATE class | Robust across drivers; SQLSTATE 08/53/57P means “the server/connection”, not “your data”. | Message string matching (fragile); “any `DBAPIError` is transient” (retries `CHECK` violations forever). |
| Full jitter | Spreads synchronised retries the most; same expected wait. | No jitter (thundering herd); equal or decorrelated jitter (fine, but less spread or harder to bound). |
| Total backoff ≤ 240 s, validated at startup | Stays under Kafka’s 300 s poll interval. | Unbounded retries (the consumer gets evicted and rebalances mid-retry). |
| Exhausted retries → stop, don’t commit, don’t DLQ | Outages shouldn’t empty the topic into the DLQ; Kafka keeps the event safe. | DLQ after N attempts regardless of cause (manual replay after every outage). |
| Stop the worker rather than skip ahead | Offsets are cumulative: skipping and committing later would silently lose the message. | Log and continue (loses it); `seek()` back and pause (possible, more moving parts). |
| DLQ value = original bytes, metadata in headers | Replayable byte for byte; works for undecodable payloads too. | A JSON envelope wrapping the payload (needs unwrapping, can’t hold invalid UTF-8 cleanly). |
| DLQ publish → `mark_dead` → commit | Never claim “dead” before the DLQ durably has it. | Commit first (loses it); mark first (loses it). |
| `dead` marker instead of `done` | Honest; its own outcome; deletable for replays. | `done` (hides the failure); no marker (every redelivery dead-lettered again). |
| Lease token + Lua compare-and-delete | Release never frees someone else’s lease. | Plain `DEL` (can delete another worker’s lease); never release (each retry waits up to 30 s). |
| Keep the lease on permanent failure until `mark_dead` | No concurrent copy dead-letters the same event meanwhile. | Release first (a racing copy could be dead-lettered twice). |
| DLQ topic: 1 partition | Low volume; one total order is easiest to inspect. | 3 partitions like the main topic (no benefit here). |
| Injected `sleep` and `random` | Retry tests run in milliseconds, deterministic. | `monkeypatch` of `asyncio.sleep`, or real sleeps (slow and flaky). |
| Integration outage via `docker pause` | Real asyncpg timeouts; the container keeps its port. | `docker stop/start` (testcontainers may re-map the port); mocking the driver (not real). |

---

## 4. Common mistakes and how this code avoids them

| Mistake | Consequence | How we avoid it |
|---|---|---|
| Retrying permanent errors | A poison message blocks the partition forever. | `Retrier` catches `TransientError` only; `test_non_transient_errors_are_never_retried`. |
| Retrying without a cap | Worker evicted from the group (300 s); endless load on a sick dependency. | `max_attempts`, `max_delay`, and the 240 s validator. |
| Backoff without jitter | Thundering herd and retry storms on recovery. | Full jitter; `test_random_jitter_stays_within_bounds`. |
| Committing before the DLQ ack | Lost message if the publish fails. | Commit only after `HandleEventMessage` returns; `test_offset_not_committed_when_the_dlq_publish_fails`. |
| “Not committing” but processing later messages | Later commit implicitly commits the failed one. | Exceptions end the consume loop; the worker restarts. |
| Dead-lettering during outages | DLQ floods with healthy events. | Exhaustion raises `RetriesExhaustedError`, never dead-letters; `test_retry_stops_at_max_attempts_and_is_not_dead_lettered`. |
| No timeouts on DB/Redis calls | A dead dependency hangs the worker instead of failing. | Connect/command/socket timeouts from env. |
| Deleting a lease you no longer own | Two workers process the same event. | Token + atomic Lua compare-and-delete; `test_release_after_expiry_does_not_delete_the_new_owners_lease`. |
| A failing rollback hiding the real error | Logs show “rollback failed” instead of “DB down”. | `__aexit__` keeps the original exception. |
| Rewriting the payload in the DLQ | Can’t replay or debug exactly what arrived. | Original bytes as the value; metadata in headers. |
| An inspection script that consumes with a group | Moves offsets; may steal partitions from a worker. | `read_dlq.py` assigns partitions manually, no `group_id`, never commits. |

---

## 5. Run and verify

```powershell
# Gate (unit + integration; integration needs Docker)
.\tasks.ps1 lint
.\tasks.ps1 test
.\.venv\Scripts\python -m pytest -m integration -v      # Redpanda + Postgres + Redis containers

# Stack (rebuild: new worker code; redpanda-init creates payment-events-dlq)
.\tasks.ps1 up
docker compose exec -T redpanda rpk topic list

# 1) A second payment for an existing order -> DLQ, worker carries on
.\scripts\send_webhook.ps1 -EventId evt_day5_pay1 -OrderRef ord_day5
.\scripts\send_webhook.ps1 -EventId evt_day5_pay2 -OrderRef ord_day5        # same order!
.\scripts\send_webhook.ps1 -EventId evt_day5_next -OrderRef ord_day5_next
.\.venv\Scripts\python scripts\read_dlq.py
docker compose exec -T redpanda rpk group describe payment-workers         # LAG 0
docker compose exec -T redis redis-cli GET idem:evt_day5_pay2              # dead

# 2) Postgres down ~10 s while an event arrives -> retries -> recovery -> 1 order
docker compose stop postgres
.\scripts\send_webhook.ps1 -EventId evt_day5_outage -OrderRef ord_day5_outage   # still 202
Start-Sleep 10; docker compose start postgres
docker compose logs worker --since 1m | Select-String 'evt_day5_outage'
```

SQL used (via `docker compose exec -T postgres psql -U payments -d payments -c "<query>"`):

```sql
SELECT order_ref, status, total_minor FROM orders WHERE order_ref LIKE 'ord_day5%' ORDER BY order_ref;
SELECT event_id FROM processed_events WHERE event_id LIKE 'evt_day5%' ORDER BY id;
SELECT count(*) AS orders_for_outage_event FROM orders WHERE order_ref = 'ord_day5_outage';
SELECT event_id, processed_at FROM processed_events WHERE event_id = 'evt_day5_outage';
```

---

## 6. What actually happened when we ran it (24 Dec, real output)

### 6.1 Second payment for an existing order → DLQ, the worker carries on

```text
-> 202 {"status":"accepted","event_id":"evt_day5_pay1"}
-> 202 {"status":"accepted","event_id":"evt_day5_pay2"}
-> 202 {"status":"accepted","event_id":"evt_day5_next"}

INFO    payment_events.process processing payment committed event_id=evt_day5_pay1
        type=payment.succeeded order_ref=ord_day5 amount=1999 USD (minor units)
INFO    payment_events.worker event processed partition=1 offset=25
INFO    payment_events.dlq dead letter published topic=payment-events-dlq partition=0 offset=0
        for payment-events/0@30
WARNING payment_events.handler event dead-lettered event_id=evt_day5_pay2 payment-events/0@30
        attempts=1 error_type=BusinessRuleViolationError: InvalidOrderStateError: order ord_day5
        cannot be paid from status paid
INFO    payment_events.worker moved to dead-letter queue partition=0 offset=30
INFO    payment_events.process processing payment committed event_id=evt_day5_next
        type=payment.succeeded order_ref=ord_day5_next amount=1999 USD (minor units)
INFO    payment_events.worker event processed partition=2 offset=0
```

Note the order in the logs: DLQ ack, *then* “moved to dead-letter queue”, then the offset commit.
There was no `transient failure … retrying` line: a permanent error is never retried.

```text
$ python scripts\read_dlq.py
--- payment-events-dlq/0@0  key=evt_day5_pay2
  error_type         BusinessRuleViolationError
  error_message      InvalidOrderStateError: order ord_day5 cannot be paid from status paid
  attempts           1
  event_id           evt_day5_pay2
  original_topic     payment-events
  original_partition 0
  original_offset    30
  failed_at          2026-12-24T06:43:50.074877+00:00
  payload:
    {
      "event_id": "evt_day5_pay2",
      "type": "payment.succeeded",
      "amount_minor": 1999,
      "currency": "USD",
      "order_ref": "ord_day5",
      "created_at": "2026-12-24T06:43:50+00:00"
    }
1 dead letter(s) in payment-events-dlq

$ rpk group describe payment-workers
TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
payment-events  0          31              31              0      <- offset 30 committed past
payment-events  1          26              26              0
payment-events  2          1               1               0

$ redis-cli GET idem:evt_day5_pay2
dead

   order_ref   | status | total_minor          event_id
---------------+--------+-------------      ---------------
 ord_day5      | paid   |        1999        evt_day5_pay1
 ord_day5_next | paid   |        1999        evt_day5_next
```

The rejected event left no order change and no `processed_events` row; its only trace is in
the DLQ.

### 6.2 Postgres stopped for ~10 s → retries → recovery → exactly 1 order

```text
postgres stopped  at 12:15:09   (06:45:09 UTC)
-> 202 {"status":"accepted","event_id":"evt_day5_outage"}      (the API only needs Kafka)
postgres started  at 12:15:20

06:45:13,700 INFO    lease released event_id=evt_day5_outage released=True
06:45:13,700 WARNING transient failure event_id=evt_day5_outage attempt=1/8, retrying in 0.08s:
                     PersistenceUnavailableError("database unavailable: gaierror(-2, 'Name or service not known')")
06:45:17,628 INFO    lease released event_id=evt_day5_outage released=True
06:45:17,628 WARNING transient failure event_id=evt_day5_outage attempt=2/8, retrying in 0.53s: ...gaierror...
06:45:22,006 INFO    lease released event_id=evt_day5_outage released=True
06:45:22,006 WARNING transient failure event_id=evt_day5_outage attempt=3/8, retrying in 1.94s: ...gaierror...
06:45:23,986 INFO    processing payment committed event_id=evt_day5_outage type=payment.succeeded
                     order_ref=ord_day5_outage amount=1999 USD (minor units)
06:45:23,987 INFO    event processed partition=2 offset=1
```

What the log shows:
- **Jitter in action.** The delays were 0.08 s, 0.53 s and 1.94 s, each a random fraction of its
  ceiling (0.5, 1, 2). Without jitter they would have been exactly 0.5, 1 and 2.
- **Each attempt took about 4 s on its own.** With the container stopped, Docker’s DNS couldn’t
  resolve `postgres` (`gaierror`), and the lookup itself takes time. So 3 retries covered the
  10-second outage.
- **The lease was released after every failure** (`released=True`), so each retry acquired it at
  once instead of waiting up to 30 s for its own stale lease.
- **The adapter boundary worked.** The use case only ever saw `PersistenceUnavailableError`, never
  a raw `socket.gaierror` or SQLAlchemy exception.

```text
    order_ref    | status | total_minor          orders_for_outage_event
-----------------+--------+-------------        -------------------------
 ord_day5_outage | paid   |        1999                                1

$ redis-cli GET idem:evt_day5_outage     -> done
$ python scripts\read_dlq.py              -> 1 dead letter(s) in payment-events-dlq   (unchanged)
$ docker compose ps worker               -> worker Up 2 minutes                     (never restarted)
```

### 6.3 Integration tests

```text
tests/integration/test_dead_letter_flow.py      real run_worker, Redpanda: 2 dead letters exactly once,
                                                committed offset 4, then 5 after restart; still 2
tests/integration/test_transient_db_outage.py   Postgres PAUSED: 2 real timeouts -> unpaused -> PROCESSED, 1 order
tests/integration/test_redis_lease.py           Lua compare-and-delete: 4 passed
tests/integration/test_crash_after_commit.py    (Day 4) still passes with the new handler
```

Full gate before each commit: ruff check + format, mypy strict (35 source files),
**184 tests passed** (unit + integration).

### 6.4 Things that went wrong today (and the fixes)

- **A garbled commit from Day 4.** `test_crash_after_commit.py` and the integration `conftest.py` had
  double-encoded punctuation (`â€”`). An earlier PowerShell 5.1 round-trip had read the UTF-8 files as
  cp1252. The fix reversed the encoding line by line; one emoji had to be rewritten by hand
  (`fix(tests)` commit). Lesson: on PS 5.1, edit files with tools that read and write UTF-8
  explicitly.
- **A flaky 1 s lease in the crash test.** On a cold Docker start, the first delivery outlived
  the lease before the test could observe it orphaned. Raised to 3 s.
- **`read_dlq.py` reported “topic does not exist”.** `consumer.topics()` fetches metadata without
  updating the consumer’s own cache. Switched to the admin client, and **check `list_topics()`
  before `describe_topics()`**: on a dev broker with auto-creation enabled, describing a missing
  topic creates it. (It did, once, while I was investigating; that junk topic was deleted with
  `rpk topic delete`.)
- **mypy caught a real bug:** `all(await f(x) for x in xs)` is an *async* generator, which `all()`
  can’t consume.
