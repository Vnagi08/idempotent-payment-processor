# Day 3 — Redis idempotency: one effect per `event_id`

> Goal of the day: the worker stops processing every delivery. Before applying an event it
> atomically claims the `event_id` in Redis (`SET NX EX`). Exactly one delivery wins and applies
> the effect; every later copy is recognised and skipped. Yesterday’s demo — same event twice,
> processed twice — now processes once.

---

## 1. What we built

| File | What it does |
|---|---|
| `src/application/ports.py` | + `IdempotencyStore` port (`try_acquire`, `mark_done`, `get_status`), `IdempotencyStatus`, `IdempotencyStoreError`. |
| `src/application/use_cases/process_payment_event.py` | `ProcessPaymentEvent`: acquire → apply → mark done; returns `PROCESSED` / `DUPLICATE` / `IN_PROGRESS`. The effect (`apply`) is injectable; today it only logs `processing payment`. |
| `src/infrastructure/idempotency/redis_store.py` | `RedisIdempotencyStore`: `SET idem:{id} processing NX EX <lease>`, `SET idem:{id} done EX <done>`, `GET`. |
| `src/infrastructure/config.py` | + `RedisSettings` (`REDIS_URL`), `IdempotencySettings` (`IDEMPOTENCY_*`: lease 30 s ≤ 240 s, done 7 days, poll 1 s; lease < done validated). |
| `src/interfaces/worker/consumer.py` | `PaymentEventMessageHandler`: decode → use case; waits on `IN_PROGRESS`; offset committed only after it returns. `run_worker` wires Redis. |
| `docker-compose.yml` | Worker depends on healthy Redis; `REDIS_URL=redis://redis:6379/0`. |
| `.env.example` | `REDIS_URL`, `IDEMPOTENCY_LEASE_TTL_SECONDS`, `IDEMPOTENCY_DONE_TTL_SECONDS`, `IDEMPOTENCY_LEASE_POLL_SECONDS`. |
| `scripts/send_burst.py` | Sends N identical signed webhooks concurrently (stdlib only). |
| `tests/fakes.py` | + `InMemoryIdempotencyStore` (atomic `try_acquire`, `expire()` to simulate TTL). |
| `tests/unit/test_process_payment_event.py` | Use case: processed / duplicate / in-progress / no `mark_done` on failure / retry after expiry. |
| `tests/unit/test_idempotency_race.py` | **Race demo**: 50 concurrent deliveries, naive GET-then-SET vs SET NX. |
| `tests/unit/test_worker_consumer.py` | Handler: processed, duplicate, poison, waits for the holder, takes over after expiry. |

---

## 2. Key concepts

### 2.1 What idempotency means here
An operation is **idempotent** if doing it many times has the same effect as doing it once.
“Mark order paid” is naturally idempotent-ish (paid twice is still paid); “create a refund row” or
“send a receipt email” is not.

We can’t stop duplicates from *arriving* (Day 2 proved they are guaranteed). So we make
**processing** idempotent: remember which `event_id`s have already had their effect, and skip
them.

```
at-least-once delivery  +  idempotent processing  =  exactly-once EFFECT
```

### 2.2 The Redis keys

| Key `idem:{event_id}` | Value | TTL | Meaning |
|---|---|---|---|
| absent | — | — | Never seen, or a lease expired → may be processed |
| present | `processing` | lease (30 s) | A worker is applying it right now |
| present | `done` | done (7 days) | Effect applied → every further copy is a duplicate |

### 2.3 The use case flow

```python
# process_payment_event.py
if not await self._store.try_acquire(event.event_id):  # SET NX EX lease
    status = await self._store.get_status(event.event_id)  # GET — only to learn WHY
    return DUPLICATE if status == "done" else IN_PROGRESS
await self._apply(event)  # the effect
await self._store.mark_done(event.event_id)  # SET done EX 7d
return PROCESSED
```

**Why acquire first, and only then ask the status?** The only check that can be trusted when
several workers act at once is the atomic `try_acquire`. A `get_status` *before* it would be
advisory — its answer may be stale by the time we act. Acquiring first is also one round trip on
the happy path (a new event). `get_status` is only used, after losing, to log the right reason.

### 2.4 Why `SET NX` is atomic and GET-then-SET isn’t

Redis executes commands **one at a time** on a single thread. `SET key value NX EX 30` is **one
command**: “if the key is absent, write it” happens with nothing else in between. Among any number
of concurrent callers, **exactly one** gets `OK`; everyone else gets `nil`.

The naive version is two commands:

```python
if await redis.get(key) is None:  # round trip 1
    # <-- every other worker can run its GET here and also see "absent"
    await redis.set(key, "processing")  # round trip 2
    process()  # ...so all of them process
```

The gap between check and write is a **race condition** (“check-then-act”). The race demo makes it
visible: 50 concurrent deliveries, identical latency for both stores — the only difference is
whether check and write are one step or two.

```text
> pytest tests/unit/test_idempotency_race.py -s
naive GET-then-SET: effect applied 50x; {PROCESSED: 50}
SET NX: effect applied 1x; {PROCESSED: 1, IN_PROGRESS: 49}
```

All 50 naive tasks did their GET before any did its SET — every one saw “absent”. With SET NX,
one task won; the other 49 were told the event was in progress.

### 2.5 Two workers racing for the same event

When does this race actually happen in our system? Keying by `event_id` (Day 2) sends all copies
to the **same partition**, so in the normal case one worker sees them **one after another** (see
§6.4: 3 workers, 20 copies, all handled by `worker-2`). Real races happen when **ownership
changes**: a rebalance hands the partition to worker B while worker A is still processing an
earlier delivery (A is slow, or briefly disconnected), and B is given the same message again.

```mermaid
sequenceDiagram
    autonumber
    participant A as Worker A
    participant R as Redis
    participant B as Worker B
    Note over A,B: Both hold a delivery of evt_1 (e.g. after a rebalance)
    A->>R: SET idem:evt_1 processing NX EX 30
    B->>R: SET idem:evt_1 processing NX EX 30
    Note over R: executes one command at a time
    R-->>A: OK (acquired)
    R-->>B: nil (key exists)
    B->>R: GET idem:evt_1
    R-->>B: "processing"
    Note over B: IN_PROGRESS → do NOT commit,<br/>wait lease_poll_seconds, retry
    A->>A: apply effect (processing payment)
    A->>R: SET idem:evt_1 done EX 604800
    A->>A: commit offset
    B->>R: SET idem:evt_1 processing NX EX 30
    R-->>B: nil
    B->>R: GET idem:evt_1
    R-->>B: "done"
    Note over B: DUPLICATE → skip, commit offset
```

### 2.6 Lease TTL vs done TTL — and how to choose them

**Lease TTL (`IDEMPOTENCY_LEASE_TTL_SECONDS`, default 30 s)** — how long a worker may hold
`processing` before others may take over.
- **Too short:** a slow-but-alive worker loses its lease mid-processing; another worker takes over
  → **double effect**. So: comfortably longer than the slowest *normal* processing (ours: ms;
  Day 4 adds a DB transaction — still well under a second).
- **Too long:** after a crash, the event waits the full lease before anyone retries it, and the
  waiting worker’s partition is blocked for that time.
- **Hard cap 240 s:** while waiting out a lease the worker keeps the message in hand; Kafka evicts
  a consumer that doesn’t come back for more within `max_poll_interval_ms` (300 s), which would
  trigger a rebalance. Config validation refuses anything above 240.

**Done TTL (`IDEMPOTENCY_DONE_TTL_SECONDS`, default 7 days)** — how long we remember “already
processed”.
- Must be longer than the longest window in which a duplicate can still arrive: provider retry
  schedules (commonly up to ~3 days), plus Kafka redelivery/replay you might do yourself.
- **Too short:** a late retry arrives after the key expired → processed again.
- **Too long:** memory. A short key with its value, TTL and Redis’s per-key overhead costs on the
  order of ~100 bytes; 1 M events/day × 7 days ≈ 7 M keys ≈ roughly 0.5–1 GB.
  Choose by retry window and volume, then let the DB constraint (Day 4) cover anything older.

**Lease poll (`IDEMPOTENCY_LEASE_POLL_SECONDS`, default 1 s)** — how often a waiting worker checks
again. Lower = faster takeover, more Redis calls.

### 2.7 What happens if a worker crashes while holding the lease

1. Worker A: `SET NX` → acquired. Starts applying. **Crashes** before `mark_done`.
2. Its offset was never committed → Kafka redelivers the message (to A after restart, or to B).
3. The new attempt: `SET NX` fails (lease still alive) → `get_status` = `processing` → `IN_PROGRESS`.
4. **We do not commit.** The handler waits and retries every second.
5. Within ≤ 30 s the lease expires → `SET NX` succeeds → apply → `mark_done` → commit.

We ran exactly this (§6.3) by planting an orphaned lease with a 10 s TTL: the worker logged
`lease held elsewhere, waiting`, then processed the event 10 s later.

**But Redis alone cannot guarantee “exactly once”:**
- **Crash after the effect, before `mark_done`:** the effect *did* happen; after lease expiry the
  event is applied **again**. Redis has no way to know the first attempt got that far.
- **Zombie worker:** A is not dead, just slow (GC pause, network partition) for longer than the
  lease. B takes over and applies; then A wakes up and applies too.
- **Redis data loss:** our Redis has no persistent volume. Lose it and every `done` marker is gone;
  later duplicates are processed again.

That is why **Day 4’s PostgreSQL transaction with `UNIQUE(event_id)` is the real safety net**: the
effect and the record “this event was applied” are written in **one transaction**, so they either
both happen or neither does — and a second insert of the same `event_id` fails, no matter which
worker, how late, or whether Redis remembers. Redis stays as the fast path that keeps almost all
duplicates away from the database.

### 2.8 How this fixes Day 2’s `evt_while_down`

Day 2: one logical payment, **four** effects — 2 copies from ambiguous publish timeouts, 1 from the
provider’s retry, 1 from redelivery after a rejected commit. Walking the same four deliveries
through today’s code (we didn’t re-stage that outage; the burst and duplicate runs in §6 exercise
the same path):

| Copy | Day 2 (observed) | Day 3 (with Redis) |
|---|---|---|
| offset 0 (first “503”, published later) | processed | **processed** → `done` |
| offset 1 (second “503”, published later) | processed | `duplicate skipped` |
| offset 2 (provider retry, 202) | processed | `duplicate skipped` |
| offset 0 redelivered (commit rejected after rebalance) | processed again | `duplicate skipped` |

One effect. (The remaining gap: a crash *between* the effect and `mark_done` — see §2.7 — closed
by the database on Day 4.)

### 2.9 Why `IN_PROGRESS` is not committed (a deliberate design choice)

The day’s spec said “`processing` → skip (another worker holds the lease)”. If “skip” also meant
*commit the offset*, then in the crash case (§2.7) the redelivered message would be committed while
the only worker that ever held the lease is dead — **the event would never be processed**. So:
`IN_PROGRESS` is skipped *for now* (no effect, no `mark_done`), and the handler retries until the
outcome is final — `DUPLICATE` (the holder finished) or `PROCESSED` (the lease expired and we took
over). The offset is committed only then. Cost: that partition waits up to one lease TTL in the
crash case. Tested in `test_in_progress_waits_until_other_worker_finishes` and
`test_in_progress_takes_over_after_lease_expires`.

> **Resolved on Day 4.** The remaining risk — a crash *after* the effect but *before*
> `mark_done`, after which the takeover would apply the event again — is now closed by the
> database: the takeover’s `INSERT` into `processed_events` hits `UNIQUE(event_id)`, is rolled back
> as a duplicate, then `mark_done` and the offset commit follow. Exactly 1 order. Proven against
> real Postgres + Redis in `tests/integration/test_crash_after_commit.py`; explained in
> [Day 4 §2.6](day4-postgres-transactions.md#26-crash-after-the-db-commit-before-mark_done-the-gap-redis-alone-cant-close).

---

## 3. Design decisions (and rejected alternatives)

| Decision | Why | Rejected alternative |
|---|---|---|
| Single `SET NX EX` for acquire | Atomic check-and-set **and** expiry in one command. | `GET` then `SET` (race, §2.4); `SETNX` then `EXPIRE` (crash between them leaves a lease that never expires). |
| Lease with a TTL | A crashed holder can’t block an event forever. | Lock without TTL — one crash blocks the event permanently. |
| Separate long `done` TTL | Recognise duplicates for days without keeping data forever. | Delete the key after processing — the next duplicate would be processed again. No TTL — unbounded memory. |
| Acquire first, `get_status` only after losing | Only the atomic op is trustworthy; 1 round trip on the happy path. | `get_status` first — advisory, extra round trip. |
| `IN_PROGRESS` → wait, don’t commit | Never lose an event whose holder crashed. | Commit and move on — loses events (§2.9). |
| Effect injected into the use case | Use case testable without side effects; Day 4 swaps in the DB. | Hard-coded logging inside the use case. |
| No lease release on failure | Simple; the lease simply expires. | `DEL` on failure — faster retry, but must not delete a lease someone else now holds (needs an ownership token). |
| No owner token on the lease | Value is just `processing`; enough with the DB as safety net. | Store a unique token and check-and-delete with a Lua script (Redlock-style) — needed only if Redis were the *only* guard. |
| Redis errors → `IdempotencyStoreError` → worker crash → restart → redelivery | At-least-once preserved; no retry logic yet. | Retry with backoff (Day 5); process without the check (would allow duplicates). |
| Lease TTL capped at 240 s | Waiting out a lease must not exceed Kafka’s poll interval. | Unbounded — a long lease would get the waiting worker evicted from the group. |

---

## 4. Common mistakes and how this code avoids them

| Mistake | Consequence | How we avoid it |
|---|---|---|
| Check-then-act with `GET` + `SET` | Concurrent copies all pass the check (50× in the demo). | One atomic `SET NX EX`. |
| `SETNX` + separate `EXPIRE` | Crash in between → key never expires → event blocked forever. | `SET ... NX EX` sets value and TTL atomically. |
| Marking `done` before the effect | Crash after marking → effect never happens, duplicates skipped → lost. | `mark_done` only after `apply` succeeds (tested). |
| Committing the offset on “in progress” | Event lost if the lease holder crashed. | Handler waits; commits only on a final outcome. |
| Lease shorter than processing time | Second worker takes over a live job → double effect. | 30 s default for ms-scale work; documented trade-off. |
| `done` TTL shorter than the retry window | Late retries processed again. | 7 days. |
| Treating Redis as the source of truth | Redis loss / zombies / crash after effect → duplicates. | Day 4: DB transaction + `UNIQUE(event_id)`. |
| Logging every poll while waiting | 30 log lines per orphaned lease. | INFO once, then DEBUG. |
| `caplog` assertions on INFO logs without setting the level | Test sees nothing (default WARNING). | `caplog.set_level(logging.INFO, ...)` — a bug we hit and fixed while writing the tests. |

---

## 5. Run and verify

```powershell
.\tasks.ps1 lint
.\tasks.ps1 test                                                     # 93 passed
.venv\Scripts\python.exe -m pytest tests/unit/test_idempotency_race.py -s   # see 50x vs 1x

.\tasks.ps1 up                                                       # rebuilds image, starts stack

# Terminal 2
.\tasks.ps1 logs worker

# 1) Same event twice -> processed once, duplicate skipped once
.\scripts\send_webhook.ps1 -EventId evt_dup_demo
.\scripts\send_webhook.ps1 -EventId evt_dup_demo
docker compose exec redis redis-cli GET idem:evt_dup_demo            # done
docker compose exec redis redis-cli TTL idem:evt_dup_demo            # ~604800

# 2) 20 identical copies at once -> exactly 1 processed
.venv\Scripts\python.exe scripts\send_burst.py --event-id evt_burst_20 --count 20

# 3) Crash while holding the lease (simulated): plant an orphaned lease, then send
docker compose exec redis redis-cli SET idem:evt_orphan_lease processing EX 10
.\scripts\send_webhook.ps1 -EventId evt_orphan_lease                 # worker waits ~10 s, then processes

# 4) Three workers: all copies still land on one of them (same key -> same partition)
docker compose up -d --scale worker=3 --wait
.venv\Scripts\python.exe scripts\send_burst.py --event-id evt_burst_3w --count 20
docker compose up -d --scale worker=1 --wait

# Inspect keys
docker compose exec redis redis-cli --scan --pattern "idem:*"
```

Use a **new event id** when repeating a demo: `done` markers live for 7 days, so a reused id is
(correctly) skipped as a duplicate.

---

## 6. What actually happened when we ran it (23 Dec, real output)

### 6.1 Same event twice → processed once

```text
> .\scripts\send_webhook.ps1 -EventId evt_dup_demo      -> 202 {"status":"accepted","event_id":"evt_dup_demo"}
> .\scripts\send_webhook.ps1 -EventId evt_dup_demo      -> 202 {"status":"accepted","event_id":"evt_dup_demo"}

api    | event published event_id=evt_dup_demo topic=payment-events partition=1 offset=2
api    | event published event_id=evt_dup_demo topic=payment-events partition=1 offset=3

worker | processing payment event_id=evt_dup_demo type=payment.succeeded order_ref=ord_42 amount=1999 USD (minor units)
worker | event processed event_id=evt_dup_demo partition=1 offset=2
worker | duplicate skipped event_id=evt_dup_demo reason=already-done partition=1 offset=3

> docker compose exec redis redis-cli GET idem:evt_dup_demo    -> done
> docker compose exec redis redis-cli TTL idem:evt_dup_demo    -> 604797
```

Both copies still reach Kafka (the API doesn’t de-duplicate — by design); the **worker** applies
the effect once. Compare Day 2 §7.2, where both offsets were “handled”.

### 6.2 Twenty identical copies at once → exactly one processed

```text
> .venv\Scripts\python.exe scripts\send_burst.py --event-id evt_burst_20 --count 20
sent 20 copies of evt_burst_20 concurrently -> {202: 20}

worker | processing payment event_id=evt_burst_20 ...
worker | event processed event_id=evt_burst_20 partition=1 offset=4
worker | duplicate skipped event_id=evt_burst_20 reason=already-done partition=1 offset=5
...
worker | duplicate skipped event_id=evt_burst_20 reason=already-done partition=1 offset=23

processing payment : 1
event processed    : 1
duplicate skipped  : 19
offsets: p1/4 … p1/23  (all 20 in partition 1)
```

### 6.3 Crash while holding the lease (simulated orphaned lease)

```text
> docker compose exec redis redis-cli SET idem:evt_orphan_lease processing EX 10
> .\scripts\send_webhook.ps1 -EventId evt_orphan_lease   -> 202

10:40:20,426 worker | lease held elsewhere, waiting event_id=evt_orphan_lease partition=1 offset=24
10:40:30,450 worker | processing payment event_id=evt_orphan_lease ...
10:40:30,451 worker | event processed event_id=evt_orphan_lease partition=1 offset=24

> docker compose exec redis redis-cli GET idem:evt_orphan_lease   -> done
```

The worker held the message without committing for exactly the remaining lease (10 s), then took
over. With “skip and commit”, this event would have been lost.

### 6.4 Three workers, twenty copies

```text
> docker compose up -d --scale worker=3 --wait
> rpk group describe payment-workers     MEMBERS 3 (one partition each)
> send_burst.py --event-id evt_burst_3w --count 20     -> {202: 20}

which worker logged evt_burst_3w:  worker-2: 21 lines
processing payment : 1
duplicate skipped  : 19
```

Same key → same partition → one owner. In steady state Kafka already serialises duplicates; Redis
is what recognises them **across time** (retries hours later) and **across owners** (rebalances,
redeliveries, zombies).
