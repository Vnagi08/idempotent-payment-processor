# Day 4 — PostgreSQL transactions: the database as the source of truth

**Goal of the day:** make the *effect* of a payment event (an order created, a refund recorded)
and the fact “this event was processed” land in Postgres **in one transaction**, guarded by
`UNIQUE(event_id)`. Redis (Day 3) stays as the fast path; the database becomes the guarantee.

Result, end to end (§6): the same webhook sent 5 times → **1 order**. Redis wiped with `FLUSHALL`
and the webhook sent again → **still 1 order** — the database caught it on its own.

---

## 1. What we built

| File | One line |
|---|---|
| `src/infrastructure/db/models.py` | SQLAlchemy 2.0 tables: `orders`, `refunds`, `processed_events` (`UNIQUE(event_id)`, `processed_at`), with a naming convention so constraints have predictable names. |
| `src/infrastructure/db/session.py` | `create_engine(settings)` (asyncpg, `pool_pre_ping`) and `create_session_factory(engine)`. |
| `src/infrastructure/config.py` | New `DatabaseSettings` (`DATABASE_URL`, pool size, SQL echo) on the worker’s settings. |
| `alembic.ini`, `migrations/env.py`, `migrations/script.py.mako` | Alembic, async template; URL from settings (or injected by tests); compares column types. |
| `migrations/versions/20261223_8d7aafbe6eec_initial_schema.py` | The first migration: creates the three tables and their constraints. |
| `src/application/ports.py` | New ports: `OrderRepository`, `RefundRepository`, `ProcessedEventRepository`, `UnitOfWork`, `UnitOfWorkFactory`, and `DuplicateEventError`. |
| `src/application/use_cases/apply_payment_event.py` | The business effect: `payment.succeeded` → new paid `Order`; `refund.created` → `Refund` + updated order. Never commits. |
| `src/application/use_cases/process_payment_event.py` | Now: Redis acquire → **one DB transaction** (processed row + effect) → `mark_done`. New outcome `REJECTED`. |
| `src/infrastructure/db/repositories.py` | Postgres repositories; maps the unique violation on `uq_processed_events_event_id` to `DuplicateEventError`; `SELECT … FOR UPDATE` on orders. |
| `src/infrastructure/db/unit_of_work.py` | `SqlAlchemyUnitOfWork`: one `AsyncSession` = one transaction shared by all three repositories; always rolls back on exit unless committed. |
| `src/domain/entities.py`, `src/domain/errors.py` | `Order.restore(...)` to rebuild an order from a row; `UnknownOrderError`. |
| `src/interfaces/worker/consumer.py` | Builds engine + UoW factory; handles `REJECTED` (log a warning, commit the offset); disposes the engine on shutdown. |
| `tests/fakes.py` | `FakeDatabase` / `FakeUnitOfWork` with *staged* writes (commit/rollback are real), journals of operations; `FakeConsumer` moved here. |
| `tests/unit/test_process_payment_event_db.py` | Success, exact operation order, refunds, duplicate via unique constraint, rollback on failed business write, retry after failure, business-rule rejections. |
| `tests/integration/conftest.py` | testcontainers: real Postgres 16 (schema built by **our Alembic migration**) and Redis 7; tables truncated per test; skipped if Docker isn’t running. |
| `tests/integration/test_postgres_idempotency.py` | Same event twice → 1/1; 10 concurrent deliveries → 1 commit + 9 duplicates; failure mid-transaction → nothing left. |
| `tests/integration/test_crash_after_commit.py` | Crash **after** the DB commit, **before** `mark_done` → lease expires → redelivery → DB detects duplicate → `mark_done` → offset commit. Exactly 1 order. |
| `Dockerfile`, `docker-compose.yml` | Image contains the migrations; one-shot `migrate` service runs `alembic upgrade head`; api and worker wait for it. |
| `tasks.ps1` | `.\tasks.ps1 migrate` runs `alembic upgrade head` from the host. |
| `scripts/send_webhook.ps1` | New `-OrderRef` parameter so each demo can use a fresh order. |

---

## 2. Key concepts

### 2.1 ACID — and why the effect and `processed_events` share one transaction

A **transaction** is a group of statements the database treats as one unit. ACID names its four
guarantees:

| Letter | Meaning | Where it shows up in our code |
|---|---|---|
| **A**tomicity | All statements commit, or none do. | `INSERT processed_events` + `INSERT orders` → one `COMMIT`. A crash before it leaves **neither** row. |
| **C**onsistency | Constraints hold after every commit. | `UNIQUE(event_id)`, `CHECK (refunded_minor <= total_minor)`, the refunds → orders foreign key. |
| **I**solation | Concurrent transactions don’t see each other’s half-done work. | Two workers inserting the same `event_id`: the second `INSERT` **waits** for the first transaction, then fails with a unique violation. |
| **D**urability | Once committed, it survives a crash. | After `COMMIT` returns, the order exists even if the worker (or Postgres) dies a millisecond later. |

**Why one transaction?** Look at the alternatives:

- *Effect first, then record the event in a second transaction:* crash between the two → the
  order exists, the event isn’t recorded → a redelivery creates the effect **again**.
- *Record the event first, then the effect in a second transaction:* crash between the two → the
  event is “processed” but nothing happened → the payment is **lost** (every retry says
  “duplicate”).

In one transaction those half-states can’t exist. Either we see both rows (the event is done,
duplicates are rejected) or neither (the event was never applied, a retry is safe). That is what
makes the effect **exactly once** even though delivery is **at least once**.

### 2.2 The database constraint is the source of truth; Redis is the fast path

```text
                    stops ~all duplicates cheaply        stops ALL duplicates, guaranteed
 Kafka message ──►  Redis  SET NX EX  ──────────────►   Postgres  UNIQUE(event_id)
                    (in memory, TTLs,                    (durable, transactional,
                     can be wiped)                         checked on every insert)
```

| | Redis (Day 3) | Postgres `UNIQUE(event_id)` (Day 4) |
|---|---|---|
| Cost of a check | ~0.1 ms, no DB connection | a transaction and an index lookup |
| Survives data loss? | No — our Redis has no volume; `FLUSHALL` wipes it | Yes — committed means durable |
| Atomic with the effect? | **No** — it’s a different system | **Yes** — same transaction |
| Forgets after | 7 days (done TTL) | never |
| Covers the crash between effect and `mark_done`? | No | **Yes** (§2.6) |

So Redis answers “*probably* already handled, don’t bother the DB”, and Postgres answers
“*definitely* already handled”. If they ever disagree, Postgres wins — the e2e demo in §6.2
deletes every Redis key and the database still refuses the duplicate.

### 2.3 Unit of Work and repositories

A **repository** hides *how* an aggregate is stored behind a collection-like interface
(`orders.get`, `orders.add`). A **Unit of Work** groups the repositories that must change
together and owns the single transaction they share — **one commit for all of them**.

The application layer only sees the ports (`application/ports.py`):

```python
class UnitOfWork(Protocol):
    @property
    def orders(self) -> OrderRepository: ...
    @property
    def refunds(self) -> RefundRepository: ...
    @property
    def processed_events(self) -> ProcessedEventRepository: ...

    async def __aenter__(self) -> Self: ...
    async def __aexit__(self, exc_type, exc, tb) -> None: ...
    async def commit(self) -> None: ...
    async def rollback(self) -> None: ...
```

The use case uses it like this (`process_payment_event.py`, shortened):

```python
async with self._uow_factory() as uow:  # BEGIN (one AsyncSession)
    await uow.processed_events.add(event)  # INSERT … may raise DuplicateEventError
    await self._apply(uow, event)  # INSERT orders / refunds, UPDATE orders
    await uow.commit()  # COMMIT — all of it, or…
# leaving the block without commit -> ROLLBACK — none of it
```

Why bother instead of calling the session directly?

- **The dependency rule:** the application layer can’t import SQLAlchemy (our architecture test
  would fail). It talks to ports; `SqlAlchemyUnitOfWork` is the adapter.
- **Testability:** `FakeUnitOfWork` stages writes and only applies them on `commit()`, so unit tests
  can prove “rollback leaves nothing behind” in milliseconds, with no database.
- **Safety by default:** `SqlAlchemyUnitOfWork.__aexit__` *always* calls `rollback()` (a no-op after
  a commit) and closes the session. Forgetting to commit can lose a write, but can never
  half-commit one.

### 2.4 Inside the transaction: `processed_events` first, then the effect

```mermaid
flowchart TD
    A[BEGIN] --> B["INSERT processed_events(event_id)<br/>flush now"]
    B -- unique violation on<br/>uq_processed_events_event_id --> D[ROLLBACK<br/>outcome DUPLICATE]
    B -- ok --> C["apply effect<br/>INSERT orders / refunds, UPDATE orders"]
    C -- DomainError --> R[ROLLBACK<br/>outcome REJECTED]
    C -- DB error / crash --> X[ROLLBACK<br/>exception → worker restarts]
    C -- ok --> E[COMMIT<br/>outcome PROCESSED]
```

Inserting the `processed_events` row **first** (and flushing it immediately) means a duplicate
fails before we read or lock the order, so duplicates do no business work at all. Atomicity would
also hold the other way round; this order is just cheaper and simpler to reason about.

`DuplicateEventError` is raised only when the violated constraint’s **name** is
`uq_processed_events_event_id` (`violated_constraint()` in `repositories.py`). Any other
`IntegrityError` — e.g. a `CHECK` failure — is a real bug and is re-raised, not silently treated
as “duplicate”.

### 2.5 The exact order of operations — and what breaks if you swap two steps

```text
1. Redis  try_acquire (SET NX EX)       ← claim the event (fast path)
2. DB     COMMIT (processed row + effect) ← make it TRUE
3. Redis  mark_done (SET done EX 7d)    ← remember it is true
4. Kafka  commit offset+1               ← stop redelivering it
```

The rule behind it: **anything that says “this event is done” (steps 3 and 4) must come after the
thing that makes it done (step 2)**; and the cheap claim (step 1) comes before the expensive
work.

| Swapped | What would happen | Consequence |
|---|---|---|
| 1 ↔ 2 (DB commit before acquire) | Every copy opens a transaction; the acquire afterwards protects nothing. | Still correct (UNIQUE), but the fast path is gone: every copy costs a transaction. Compare `test_idempotency_race.py`: 50 racing copies open **1** transaction behind `SET NX`, **50** behind a naive check-then-set store. |
| 1 ↔ 3 (mark_done before acquire) | `done` is written first, so our own acquire fails and we return `DUPLICATE`. | Event **never processed** — lost. |
| 1 ↔ 4 (offset commit before acquire) | Offset committed before any work (at-most-once). Crash afterwards → no redelivery. | Event **lost**. |
| 2 ↔ 3 (mark_done before DB commit) | Commit fails or worker crashes after `mark_done`: Redis says `done`, DB has nothing. Every redelivery stops at Redis. | Event **lost** for 7 days (done TTL) — the DB never gets a chance to help. |
| 2 ↔ 4 (offset commit before DB commit) | Crash between them: offset committed, no effect. | Event **lost** (at-most-once again). |
| 3 ↔ 4 (offset commit before mark_done) | Crash between them: effect committed, offset committed, Redis still `processing` until the lease expires. | **Harmless**: a later copy waits out the lease, the DB says duplicate, `mark_done` is written. Just slower. |

Only the last swap is safe — because the DB commit already happened. Every unsafe swap is
“claim done before it is done”.

### 2.6 Crash after the DB commit, before `mark_done` (the gap Redis alone can’t close)

Day 3 §2.7 left this open: the effect happened, but Redis still says `processing`. Now:

```mermaid
sequenceDiagram
    participant K as Kafka
    participant W1 as Worker (attempt 1)
    participant W2 as Worker (attempt 2)
    participant R as Redis
    participant P as Postgres

    K->>W1: event (offset 7)
    W1->>R: SET idem:evt NX EX 1s → OK
    W1->>P: BEGIN, INSERT processed_events, INSERT orders, COMMIT
    Note over W1: 💥 crash before mark_done<br/>offset NOT committed
    K->>W2: redelivery (offset 7)
    W2->>R: SET NX → fails, GET → "processing"
    Note over W2: IN_PROGRESS → wait, don’t commit (Day 3 §2.9)
    Note over R: lease expires
    W2->>R: SET NX → OK
    W2->>P: BEGIN, INSERT processed_events → unique violation
    W2->>P: ROLLBACK (duplicate detected by database)
    W2->>R: SET idem:evt done EX 7d
    W2->>K: commit offset 8
    Note over P: still exactly 1 order
```

This is exactly `tests/integration/test_crash_after_commit.py`, run against real Postgres and
Redis containers: a `RedisIdempotencyStore` subclass whose first `mark_done` raises, a 1 s lease,
and two passes of a fake consumer over the same record. It asserts: after the crash — 1 order, Redis
`processing`, **no offset committed**; after redelivery — waited for the lease, 1 order, 1
processed row, Redis `done`, offset **8** committed.

The same mechanism also covers the other Day 3 gaps: a **zombie worker** that finishes late
(its `INSERT` fails on the constraint) and **Redis data loss** (§6.2).

### 2.7 Concurrency inside Postgres

- **Same event, two transactions at once** (`test_concurrent_deliveries_in_separate_transactions_commit_once`,
  Redis bypassed): both `INSERT` the same `event_id`. Postgres makes the second wait on the
  unique index until the first transaction ends; when the first commits, the second fails →
  `DUPLICATE`. 10 concurrent attempts → 1 `PROCESSED`, 9 `DUPLICATE`, 1 order.
- **Two different refunds for the same order at once:** both read the order, both add their amount
  to `refunded_minor`, the second write overwrites the first — a **lost update**.
  `SqlOrderRepository.get` uses `SELECT … FOR UPDATE`, so the second transaction waits for the
  first to commit and then reads the updated total.

### 2.8 Alembic migrations

A **migration** is a versioned script that changes the schema (`upgrade()`) and can undo it
(`downgrade()`). Alembic stores the current version in the `alembic_version` table, so
`alembic upgrade head` applies exactly the scripts that haven’t run yet, and running it again does
nothing.

| Piece | Our choice |
|---|---|
| Template | `alembic init -t async migrations` — `env.py` runs migrations through our async engine. |
| URL | Not in `alembic.ini`. `env.py` takes `config.attributes["database_url"]` (set by the integration tests) or `DatabaseSettings().url` (env var / `.env`). |
| Autogenerate | `target_metadata = Base.metadata`, `compare_type=True`. We generated the initial migration from the models, then **read it**. |
| Naming convention | `MetaData(naming_convention=…)` gives constraints stable names (`uq_processed_events_event_id`) — the code matches on that name. |
| Drift check | `alembic check` → “No new upgrade operations detected” means models and migrations agree. |
| On stack start | One-shot compose service `migrate` runs `alembic upgrade head` once Postgres is healthy; `api` and `worker` depend on it with `service_completed_successfully`. |
| In tests | `tests/integration/conftest.py` runs `command.upgrade(config, "head")` against the container, so the tests exercise the **real** migration, not `create_all()`. |

### 2.9 The full flow

```mermaid
sequenceDiagram
    autonumber
    participant Prov as Payment provider
    participant API as FastAPI
    participant K as Kafka (Redpanda)
    participant W as Worker
    participant R as Redis
    participant P as Postgres

    Prov->>API: POST /webhooks/payments + X-Signature
    API->>API: verify HMAC (401) → validate (422)
    API->>K: publish key=event_id (acks=all)
    K-->>API: ack
    API-->>Prov: 202 Accepted
    K->>W: poll → record (partition p, offset n)
    W->>R: SET idem:{event_id} processing NX EX 30
    alt acquired
        W->>P: BEGIN
        W->>P: INSERT processed_events (event_id)
        alt unique violation
            W->>P: ROLLBACK → DUPLICATE
        else new event
            W->>P: INSERT orders / refunds (+ SELECT … FOR UPDATE)
            W->>P: COMMIT → PROCESSED
        end
        W->>R: SET idem:{event_id} done EX 604800
        W->>K: commit offset n+1
    else key is "done"
        W->>K: commit offset n+1 (DUPLICATE)
    else key is "processing"
        W->>W: wait, retry — no commit (IN_PROGRESS)
    end
```

(`REJECTED` — a business rule broken, e.g. refund for an unknown order — rolls back, is **not**
marked done, logs a warning, and commits the offset. Day 5 sends these to a DLQ.)

> **Updated on Day 5.** `REJECTED` is gone: a broken business rule now raises
> `BusinessRuleViolationError` (a `PermanentError`), the worker publishes the original message to
> `payment-events-dlq`, marks it `dead` in Redis, and only then commits the offset. Database
> errors are no longer fatal at once either: they are classified as transient and retried with
> backoff. See [Day 5](day5-retries-dlq.md).

---

## 3. Design decisions (and rejected alternatives)

| Decision | Why | Rejected alternative |
|---|---|---|
| Effect + `processed_events` in **one** transaction | Atomic: no “done but not applied” or “applied but not done” state (§2.1). | Two transactions, or Redis as the only record — both leave a crash window. |
| Database `UNIQUE(event_id)` as source of truth | Durable, transactional, enforced even for concurrent writers. | Application-level `SELECT` then `INSERT` — check-then-act race, same as Day 3’s GET-then-SET. |
| Keep Redis in front | Most duplicates never open a DB transaction. | DB only — correct, but every duplicate costs a transaction and a connection. |
| Insert `processed_events` **first** and flush | Duplicate fails before any business read/lock. | Effect first — atomic too, but duplicates would do work and take row locks before failing. |
| Match the violated constraint **by name** | Only the event-id constraint means “duplicate”; other violations are bugs. | Treat any `IntegrityError` as duplicate — would hide real errors and drop events. |
| `mark_done` also on DB `DUPLICATE` | The event *is* done (we probably crashed after commit); later copies should stop at Redis. | Skip `mark_done` — every future copy would hit the DB again. |
| New outcome `REJECTED`: rollback, not done, commit offset | Retrying a broken business rule won’t fix it; blocking the partition would stop all other events. | Crash/retry forever (poison message); mark done (would hide it). DLQ arrives Day 5. |
| DB errors propagate (worker crashes, restarts, redelivers) | Same as Redis errors on Day 3: at-least-once preserved, simple. | Retry with backoff in-process — Day 5. |
| `SELECT … FOR UPDATE` when loading an order | Concurrent refunds on one order can’t lose an update. | Optimistic locking with a version column — fine too, but needs retry logic; plain overwrite — lost updates. |
| **asyncpg** driver | Fast, mature, works with the default Windows asyncio loop. | psycopg 3 async — can’t run on Windows’ default `ProactorEventLoop` (needs the selector loop), which would complicate tests and `tasks.ps1 run` on this machine. |
| `expire_on_commit=False` | Objects stay readable after commit without an extra query (and without an implicit async lazy-load error). | Default `True` — attribute access after commit would trigger I/O. |
| Refund id = refund event’s `event_id` | The payload has no separate refund id; the event id is unique and stable. | Generate a UUID — a redelivered event would create a second refund row id. |
| Migrations in a one-shot `migrate` service | Runs once per `up`, before api/worker; fails loudly; nothing races to migrate. | Migrate inside worker startup — several replicas would race; `create_all()` — no versioning, no downgrades. |
| Integration tests on **testcontainers** | Real Postgres semantics (locks, constraints, asyncpg errors) and real Redis, created and destroyed by the tests. | SQLite — different locking and error types; sharing the dev compose DB — tests would depend on (and wipe) dev data. |

---

## 4. Common mistakes and how this code avoids them

| Mistake | Consequence | How we avoid it |
|---|---|---|
| Committing the effect and the “processed” record separately | Crash window: double effect or lost event. | One `UnitOfWork`, one `commit()`. |
| `mark_done` (or offset commit) before the DB commit | A failed commit leaves the event marked done → lost. | Order fixed in `execute()`; `test_operation_order_is_acquire_then_db_commit_then_mark_done` checks the journal is `try_acquire → db_commit → mark_done`. |
| Trusting Redis as the only guard | Redis loss / crash after effect → double processing. | `UNIQUE(event_id)`; §6.2 proves it with `FLUSHALL`. |
| `SELECT` to check “already processed?” then `INSERT` | Two transactions both see “no” → both insert (without a constraint) or one crashes with an unhandled error. | We just `INSERT` and let the constraint decide; the violation is an expected, mapped outcome. |
| Catching every `IntegrityError` as “duplicate” | A broken `CHECK` or FK is silently dropped. | Constraint-name match; anything else is re-raised. |
| Forgetting to roll back after an error | Connection returned to the pool in a failed transaction; next user gets errors. | `__aexit__` always rolls back and closes. |
| Business rule failures retried forever | Partition blocked behind a poison event. | `REJECTED` → offset committed, warning logged. |
| Read-modify-write without a lock | Lost update of `refunded_minor`. | `with_for_update=True` in `SqlOrderRepository.get`. |
| Editing the schema by hand / with `create_all()` | Environments drift; no way to upgrade existing databases. | Alembic revisions; `alembic check` shows no drift; tests build the schema from the migration. |
| Hard-coding the DB URL in `alembic.ini` | Secrets in git; wrong host inside containers. | URL from `DATABASE_URL`; compose overrides it with `postgres:5432` for containers. |
| Integration tests that need Docker failing everyone’s run | Red test suite on machines without Docker. | `conftest.py` pings Docker and skips `integration` tests if it’s not running. |

---

## 5. Run and verify

```powershell
# Unit tests (fast, no Docker) and the full gate
.\tasks.ps1 lint
.\tasks.ps1 test                          # includes integration tests if Docker is running

# Integration tests only (testcontainers starts Postgres + Redis, ~10-20 s)
.\.venv\Scripts\python -m pytest -m integration -v

# Migrations from the host (uses DATABASE_URL from .env; ours is on port 55432)
.\tasks.ps1 migrate
.\.venv\Scripts\alembic current            # -> 8d7aafbe6eec (head)
.\.venv\Scripts\alembic check              # -> No new upgrade operations detected.

# Whole stack — `migrate` runs automatically before api/worker
.\tasks.ps1 up
docker compose ps -a                       # migrate: Exited (0)
docker compose logs migrate

# E2E: same webhook 5x, then bypass Redis and send again
1..5 | % { .\scripts\send_webhook.ps1 -EventId evt_day4_e2e -OrderRef ord_day4 }
docker compose exec -T redis redis-cli FLUSHALL
.\scripts\send_webhook.ps1 -EventId evt_day4_e2e -OrderRef ord_day4
docker compose logs worker | Select-String evt_day4_e2e
```

SQL used to verify (run with
`docker compose exec -T postgres psql -U payments -d payments -c "<query>"`):

```sql
SELECT order_ref, status, total_minor, currency, refunded_minor FROM orders WHERE order_ref = 'ord_day4';
SELECT count(*) AS orders_for_ord_day4 FROM orders WHERE order_ref = 'ord_day4';
SELECT id, event_id, event_type, processed_at FROM processed_events WHERE event_id = 'evt_day4_e2e';
SELECT count(*) AS processed_rows FROM processed_events WHERE event_id = 'evt_day4_e2e';
```

---

## 6. What actually happened when we ran it (23 Dec, real output)

### 6.1 The stack starts with migrations

```text
>> docker compose up -d --build --wait
 Container payment-events-migrate-1 Started
 Container payment-events-redpanda-init-1 Exited
 Container payment-events-migrate-1 Exited
 Container payment-events-worker-1 Started
 Container payment-events-api-1 Started
 ...
 Container payment-events-worker-1 Healthy
 Container payment-events-api-1 Healthy

$ docker compose logs migrate
INFO  [alembic.runtime.migration] Context impl PostgresqlImpl.
INFO  [alembic.runtime.migration] Will assume transactional DDL.

SERVICE         STATUS
api             Up 8 seconds (healthy)
migrate         Exited (0) 9 seconds ago
worker          Up 8 seconds
```

The database was already at `head` (we had run `.\tasks.ps1 migrate` while building), so
`migrate` had nothing to apply and exited 0 — re-running migrations is a no-op.

### 6.2 Same webhook 5 times → 1 order; Redis wiped → still 1 order

Before: `orders` = 0, `processed_events` = 0.

```text
-> 202 {"status":"accepted","event_id":"evt_day4_e2e"}      (× 5)

INFO payment_events.process processing payment committed event_id=evt_day4_e2e
     type=payment.succeeded order_ref=ord_day4 amount=1999 USD (minor units)
INFO payment_events.worker event processed event_id=evt_day4_e2e partition=0 offset=24
INFO payment_events.worker duplicate skipped event_id=evt_day4_e2e partition=0 offset=25
INFO payment_events.worker duplicate skipped event_id=evt_day4_e2e partition=0 offset=26
INFO payment_events.worker duplicate skipped event_id=evt_day4_e2e partition=0 offset=27
INFO payment_events.worker duplicate skipped event_id=evt_day4_e2e partition=0 offset=28
```

```text
 order_ref | status | total_minor | currency | refunded_minor
-----------+--------+-------------+----------+----------------
 ord_day4  | paid   |        1999 | USD      |              0

 orders_for_ord_day4
---------------------
                   1

 id |   event_id   |    event_type     |         processed_at
----+--------------+-------------------+-------------------------------
  1 | evt_day4_e2e | payment.succeeded | 2026-12-23 11:01:49.748732+00

$ redis-cli GET idem:evt_day4_e2e
done
```

Copies 2–5 were stopped by **Redis** (`duplicate skipped` with no DB line). Now bypass it:

```text
$ redis-cli FLUSHALL
OK
$ redis-cli EXISTS idem:evt_day4_e2e
0
-> 202 {"status":"accepted","event_id":"evt_day4_e2e"}

INFO payment_events.process duplicate detected by database (processed_events) event_id=evt_day4_e2e
INFO payment_events.worker duplicate skipped event_id=evt_day4_e2e partition=0 offset=29

 orders_for_ord_day4
---------------------
                   1

 processed_rows
----------------
              1

$ redis-cli GET idem:evt_day4_e2e
done
```

Redis knew nothing, so the worker acquired a fresh lease and opened a transaction — and
`UNIQUE(event_id)` refused it. Still **1 order**. The worker then wrote `done` back into Redis, so
the next copy will stop at the fast path again.

### 6.3 Integration tests against real containers

```text
tests/integration/test_crash_after_commit.py::test_crash_after_db_commit_before_mark_done_still_yields_one_order PASSED
tests/integration/test_postgres_idempotency.py::test_same_event_twice_gives_one_order_and_one_processed_row PASSED
tests/integration/test_postgres_idempotency.py::test_concurrent_deliveries_in_separate_transactions_commit_once PASSED
tests/integration/test_postgres_idempotency.py::test_failure_after_business_write_rolls_back_everything PASSED
====================== 4 passed, 102 deselected in 7.37s ======================
```

Full gate before each commit: ruff check + format, mypy strict (30 source files), **106 tests
passed** (unit + integration).
