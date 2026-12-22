# Day 2 — Kafka: durable hand-off from API to worker

> Goal of the day: the webhook API stops just logging and instead **publishes** each validated
> event to Kafka (Redpanda). A separate **worker** consumes the topic and commits offsets
> **manually**, only after handling each event. We then prove, end to end, that the same webhook
> sent twice is processed twice — the problem the rest of the project solves.

---

## 1. What we built

| File | What it does |
|---|---|
| `src/application/ports.py` | `EventQueue` port (a `Protocol` with `publish(event)`) + `EventPublishError`. |
| `src/application/use_cases/ingest_webhook.py` | `IngestWebhook` use case: hand a validated `PaymentEvent` to the `EventQueue`. |
| `src/infrastructure/config.py` | `KafkaSettings` (`KAFKA_*` env vars), `ApiSettings` (was `Settings`), `WorkerSettings`. |
| `src/infrastructure/messaging/codec.py` | JSON wire format: `encode_event` / `decode_event`; bad bytes → `EventDecodeError`. |
| `src/infrastructure/messaging/kafka_queue.py` | `KafkaQueue` adapter: aiokafka producer, key = `event_id`, `acks="all"`, idempotent producer, publish timeout; Kafka errors → `EventPublishError`. |
| `src/interfaces/api/app.py` | Route now calls `IngestWebhook`; `EventPublishError` → **503 + Retry-After**; Kafka producer started/stopped in the FastAPI lifespan. |
| `src/interfaces/worker/consumer.py` | Consumer in group `payment-workers`, auto-commit **off**; handle → then commit `offset + 1`; a commit rejected after a rebalance is logged, not fatal. |
| `src/interfaces/worker/__main__.py` | `python -m interfaces.worker`; graceful stop on SIGTERM/SIGINT. |
| `Dockerfile`, `.dockerignore` | One image for API and worker; deps cached in their own layer; non-root user; `.env` never enters the image. |
| `docker-compose.yml` | Adds `redpanda-init` (creates the topic with 3 partitions), `api`, `worker` (both `restart: unless-stopped`). |
| `tasks.ps1` | `up` now builds; new `logs [service]` and `worker`. |
| `tests/fakes.py` | `InMemoryEventQueue` fake (records events, can be made to fail). |
| `tests/unit/test_ingest_webhook.py` | Use case: success, publish failure, duplicates not filtered. |
| `tests/unit/test_webhook_endpoint.py` | + 202 means enqueued, 503 + Retry-After, rejected requests aren’t enqueued. |
| `tests/unit/test_codec.py` | Round trip, exact wire format, poison messages. |
| `tests/unit/test_worker_consumer.py` | Consume loop with a fake consumer: commits `offset + 1`, survives a rejected commit, skips poison messages. |

---

## 2. The big picture

```mermaid
sequenceDiagram
    autonumber
    participant P as Payment provider
    participant API as API (FastAPI)
    participant UC as IngestWebhook
    participant K as Kafka topic payment-events<br/>(3 partitions)
    participant W as Worker (group payment-workers)

    P->>API: POST /webhooks/payments (signed)
    API->>API: verify HMAC (401) + validate (422)
    API->>UC: execute(event)
    UC->>K: publish key=event_id, value=JSON (acks=all)
    alt broker acknowledged
        K-->>UC: partition=1, offset=7
        UC-->>API: ok
        API-->>P: 202 Accepted
    else broker down / timeout
        K--xUC: KafkaError / timeout
        UC-->>API: EventPublishError
        API-->>P: 503 + Retry-After: 5
        Note over P: provider retries later
    end

    W->>K: fetch from assigned partitions
    K-->>W: record (partition=1, offset=7)
    W->>W: handle_message (decode + log)
    W->>K: commit offset 8 for partition 1
    Note over W,K: crash before commit ⇒ record 7 is redelivered
```

### Ports and adapters in our code

```mermaid
flowchart LR
    R["interfaces/api/app.py<br/>route"] --> UC["application<br/>IngestWebhook"]
    UC --> PORT(["application.ports<br/>EventQueue (Protocol)"])
    KQ["infrastructure<br/>KafkaQueue"] -. implements .-> PORT
    FQ["tests/fakes.py<br/>InMemoryEventQueue"] -. implements .-> PORT
    KQ --> AK["aiokafka"]
```

`IngestWebhook` only knows `EventQueue`. In production `create_app()` plugs in `KafkaQueue`; in
tests the fixture plugs in `InMemoryEventQueue`. Same use case, no Kafka needed for unit tests.

---

## 3. Key concepts

### 3.1 Topic
A named, durable, append-only log of messages. Ours is `payment-events`. Unlike a classic queue,
reading a message doesn’t delete it; messages stay for the retention period and each consumer
group tracks its own position.

### 3.2 Partition
A topic is split into **partitions** — independent ordered logs. Our topic has **3**
(created explicitly by `redpanda-init`).

- **Ordering is guaranteed only within a partition.**
- Partitions are the unit of **parallelism**: a group can have at most one active consumer per
  partition, so 3 partitions ⇒ up to 3 workers sharing the load.

### 3.3 Why we key by `event_id`
A message’s **key** decides its partition: `partition = hash(key) % number_of_partitions`. So every
message with the same key lands in the **same partition**, in order.

```python
# kafka_queue.py
await self._producer.send_and_wait(topic, key=event.event_id.encode(), value=encode_event(event))
```

Consequences for us:
- **All duplicates of one event go to the same partition**, so they are consumed by the **same
  worker, one after the other** — never by two workers at the same instant *from Kafka alone*.
  (We still need a lock later: rebalances and redeliveries can break this assumption.)
- Different events spread evenly across partitions → parallelism.

Alternatives: **no key** (round-robin — duplicates could be processed in parallel by different
workers); **key by `order_ref`** (would give per-order ordering, e.g. refund after payment — a
valid future choice, but today our unit of idempotency is the event).

You’ll see it in the demo: the same `event_id` sent twice lands in the **same partition** at
**consecutive offsets**.

### 3.4 Offset
Every message in a partition gets a sequential number: 0, 1, 2, … That is its **offset**. Offsets
are never reused, so `(topic, partition, offset)` uniquely identifies a message.

### 3.5 Consumer group
Consumers sharing a `group_id` (ours: `payment-workers`) form a **group**:
- Kafka **assigns each partition to exactly one member**; members split the work.
- The group stores a **committed offset per partition** = “where to resume”.
- If a member joins, leaves or dies, a **rebalance** reassigns partitions. The new owner resumes
  from the **committed** offset — not from wherever the old member got to.

Scale out with `docker compose up -d --scale worker=3` — each worker gets one partition.

### 3.6 Manual vs auto commit
The committed offset is the *next* message to read. That is why we commit `offset + 1`:

```python
# consumer.py
async for record in consumer:
    handle_message(record.value, record.partition, record.offset)
    await consumer.commit({TopicPartition(record.topic, record.partition): record.offset + 1})
```

| | Auto commit (`enable_auto_commit=True`) | Manual commit (ours) |
|---|---|---|
| When is the offset committed? | Every N ms in the background, whether or not handling finished | Right **after** we finish handling |
| Crash mid-handling | Offset may already be committed → message **lost** | Offset not committed → message **redelivered** |
| Guarantee | Effectively at-most-once for in-flight messages | **At-least-once** |

For payments, **losing** an event (a paid order never marked paid) is unacceptable. Processing it
twice is a solvable problem (idempotency). So we choose manual commit after handling.

### 3.7 At-least-once delivery — and why it *guarantees* duplicates

There is always a gap between “side effect done” and “offset committed”:

```mermaid
sequenceDiagram
    participant W1 as Worker A
    participant K as Kafka
    participant W2 as Worker B
    K->>W1: record offset 7 (evt_1)
    W1->>W1: handle evt_1 (effect happens)
    Note over W1: 💥 crash BEFORE commit
    Note over K: committed offset still 7
    K->>W2: rebalance → partition reassigned
    K->>W2: record offset 7 (evt_1) AGAIN
    W2->>W2: handle evt_1 (effect happens AGAIN)
    W2->>K: commit 8
```

Shrinking the gap doesn’t remove it. And duplicates also come from **outside Kafka**: the provider
retries when it doesn’t get our 202 in time (e.g. we published, but the response was lost), so the
**same event is published twice** at two different offsets. That’s exactly what the demo shows.

Delivery semantics summary:
- **At-most-once**: commit before handling → no duplicates, may lose.
- **At-least-once**: commit after handling → no loss, duplicates. ← us
- **Exactly-once *effect***: at-least-once **+ idempotent handling** (Redis lock + DB
  `UNIQUE(event_id)` in later phases). This is the realistic goal; “exactly-once delivery” across
  HTTP, Kafka and a database doesn’t exist.

### 3.8 Why the API returns 202 / 503

- **202 Accepted** — we return it **only after the broker acknowledges** the write (`acks="all"`).
  At that point the event is durable; it will be processed even if the API process dies a moment
  later. Returning 202 *before* publishing would risk losing an event while telling the provider
  “we have it” — the provider would never resend it.
- **503 Service Unavailable + `Retry-After: 5`** — if Kafka is down or doesn’t acknowledge within
  `KAFKA_PUBLISH_TIMEOUT_SECONDS`, we haven’t stored the event, so we must make the provider **try
  again**. 5xx is the universal “retry” signal for webhook senders; 4xx would mean “your request is
  wrong, don’t retry” and the event would be lost.
- The publish timeout (5 s) is deliberately below typical provider timeouts (~10–30 s), so the
  provider gets a clear 503 rather than its own timeout.

| Situation | Status | Provider does |
|---|---|---|
| Bad signature | 401 | Stops (or alerts) — retrying won’t help |
| Invalid payload | 422 | Stops — retrying won’t help |
| Kafka unavailable | 503 | **Retries** later |
| Durably enqueued | 202 | Done |

### 3.9 Producer settings that matter
- `acks="all"` — acknowledged only when all in-sync replicas have it.
- `enable_idempotence=True` — the broker drops duplicates caused by the **producer’s own internal
  retries** (e.g. ack lost on the network). It does **not** de-duplicate two separate webhook
  deliveries — those are two different `publish()` calls.

### 3.10 Poison messages
A message that can never be decoded would fail forever and block its partition. Today the worker
**logs and skips** it (commits past it). A dead-letter queue replaces this in a later phase.

### 3.11 A publish timeout is *ambiguous*
`asyncio.timeout(...)` around `send_and_wait` cancels our **wait** for the acknowledgement, not the
**send**: the message can already be in the producer’s buffer (or on the wire) and still reach the
broker later. So after a timeout the honest answer is “**maybe** published”.

The API still returns **503** — it is the only safe answer, because if the event was *not*
published and we said 202, it would be lost forever. The price: when it *was* published, the
provider’s retry adds another copy. We saw both outcomes on the same day (see §7.4). There is no
way to fix this at the producer; it is one more reason processing must be idempotent.

### 3.12 Rebalances can reject a commit
When the group rebalances (a member joins/leaves, the broker restarts, handling takes too long),
partitions may move to another member, and Kafka **rejects commits from the old generation**
(`CommitFailedError`). That message was handled but not committed, so it **will be redelivered** —
at-least-once again. The worker must treat this as normal: log it and keep consuming, not crash
(see §7.5 — we found this bug in the end-to-end run).

---

## 4. Design decisions (and rejected alternatives)

| Decision | Why | Rejected alternative |
|---|---|---|
| `EventQueue` as a `Protocol` in the application layer | Use case is testable without Kafka; Kafka is swappable. | Calling aiokafka directly in the route — untestable, violates the dependency rule. |
| Kafka errors translated to `EventPublishError` in the adapter | No aiokafka type leaks into application/interfaces code. | Catching `KafkaError` in the route — couples HTTP layer to Kafka. |
| Return 202 only after broker ack | 202 is a durability promise. | Fire-and-forget publish (`send()` without waiting) — faster, but can lose events. |
| Key = `event_id` | Duplicates co-located and ordered in one partition. | No key (round-robin); `order_ref` (per-order ordering — maybe later). |
| Topic created explicitly with 3 partitions | Partition count is a design decision; enables 3 parallel workers. | Broker auto-create — default partition count, silent typos create new topics. |
| Manual commit after handling | At-least-once: never lose a payment event. | Auto commit — can lose in-flight events on crash. |
| Commit per message | Simplest correct model; smallest redelivery window. | Batch commits — faster, but more redeliveries after a crash. |
| `auto_offset_reset="earliest"` | A new group doesn’t skip events published before it started. | `latest` — silently ignores the backlog. |
| Skip undecodable messages (for now) | One bad message must not block a partition forever. | Crash/retry forever; DLQ (later phase). |
| Separate `ApiSettings` / `WorkerSettings` sharing `KafkaSettings` | Worker shouldn’t need the webhook secret. | One `Settings` with everything required everywhere. |
| One Docker image, two commands | One build, identical code in API and worker. | Two Dockerfiles — duplication and drift. |
| Dependencies installed in a separate image layer | Code edits don’t re-download packages. | `COPY . .` then `pip install .` — every edit reinstalls everything. |
| Keep **pip** in the Dockerfile (not uv) | We planned to switch to uv only if pip stalled > ~5 min. Measured: it didn’t — the “stalled” first build had actually finished before the IDE crashed; the rebuild was fully cached (2 s) and a dependency rebuild takes seconds. Changing tools without a measured problem adds complexity for nothing. | uv multi-stage build — faster cold installs; worth it if image builds become a bottleneck (e.g. in CI). |
| `CommitFailedError` → log + continue | A rebalance is routine; the message is redelivered anyway. | Crash and rely on restart — slower recovery and a noisy restart loop during broker blips. |
| `restart: unless-stopped` on api/worker | Backstop for crashes we didn’t anticipate; worker resumes from the committed offset. | No restart policy — one crash silently stops all processing (happened in §7.5). |
| 503 on publish timeout, even though it may have been published | Losing an event is worse than a duplicate. | 202 on timeout — risks silent loss. |

---

## 5. Common mistakes and how this code avoids them

| Mistake | Consequence | How we avoid it |
|---|---|---|
| Returning 202 before the broker acks | Event lost while provider thinks it’s delivered. | `send_and_wait` with `acks="all"`, then 202. |
| Returning 4xx when the queue is down | Provider won’t retry → event lost. | 503 + `Retry-After`. |
| Auto commit for important events | Crash after commit, before processing → lost. | `enable_auto_commit=False`, commit after handling. |
| Committing `offset` instead of `offset + 1` | The last message is re-read on every restart. | Commit `record.offset + 1`. |
| Assuming Kafka delivers exactly once | Double charges/refunds. | Design for at-least-once; idempotency in later phases. |
| Thinking `enable_idempotence` removes all duplicates | It only covers producer-internal retries. | Explicitly documented; de-dup by `event_id` later. |
| No message key | Duplicates processed concurrently by different workers. | Key = `event_id`. |
| Killing the worker without leaving the group | Partitions stall until the session timeout. | SIGTERM handler → `consumer.stop()`. |
| Baking `.env` into the image | Secret leaks with the image. | `.dockerignore`; secrets injected at runtime via `env_file`. |
| Using `localhost:19092` inside containers | Container can’t reach the broker. | Compose sets `KAFKA_BOOTSTRAP_SERVERS=redpanda:9092` (internal listener). |
| Treating a publish timeout as “not published” | Extra copies on the topic after the provider retries. | Documented as ambiguous; duplicates handled downstream (later phases). |
| Letting `CommitFailedError` crash the worker | One broker restart stops all processing. | Caught, logged, consumption continues; regression test. |
| No restart policy for workers | A single crash leaves the partitions unconsumed (lag grows silently). | `restart: unless-stopped`. |

---

## 6. Run and verify

### Unit tests and lint
```powershell
.\tasks.ps1 lint      # ruff + format + mypy strict
.\tasks.ps1 test      # 81 passed
```

### End-to-end: the duplicate demo

Default ports: API **8000**, Kafka **19092**, Redis **6379**. On this machine a native Windows
PostgreSQL service owns 5432, so `.env` sets `POSTGRES_PORT=55432` for the compose Postgres (nothing
uses Postgres from the host yet). If 5432 is free on your machine, you can leave it at 5432.

```powershell
# 1) Build and start everything (postgres, redis, redpanda, topic init, api, worker)
.\tasks.ps1 up
docker compose ps

# 2) Look at the topic: 3 partitions
docker compose exec redpanda rpk topic describe payment-events

# 3) Terminal 2 — follow the worker
.\tasks.ps1 logs worker

# 4) Terminal 1 — send one webhook with a fixed event_id
.\scripts\send_webhook.ps1 -EventId evt_dup_demo
#    -> 202 {"status":"accepted","event_id":"evt_dup_demo"}
#    worker: event handled event_id=evt_dup_demo ... partition=P offset=N

# 5) Send the SAME webhook again (same event_id — what a provider retry looks like)
.\scripts\send_webhook.ps1 -EventId evt_dup_demo
#    -> 202 again
#    worker: event handled event_id=evt_dup_demo ... partition=P offset=N+1   <-- processed TWICE

# 6) Inspect the consumer group: committed offsets and lag (lag 0 = all handled)
docker compose exec redpanda rpk group describe payment-workers

# 7) See 503: stop the broker, send (takes ~5 s = publish timeout), start it again
docker compose stop redpanda
.\scripts\send_webhook.ps1 -EventId evt_while_down     # -> 503 (PowerShell 5.1 hides the body)
docker compose start redpanda                          # wait until `docker compose ps` says healthy
.\scripts\send_webhook.ps1 -EventId evt_while_down     # the provider's retry -> 202

# 7b) List everything on the topic (-n = how many to read; it waits if you ask for more than exist)
docker compose exec redpanda rpk topic consume payment-events -o start -n 6 -f "p=%p o=%o key=%k\n"

# 8) Tear down
.\tasks.ps1 down
```

**What to notice:** both deliveries of `evt_dup_demo` land in the **same partition** (same key),
at **consecutive offsets**, and the worker handles **both**. Nothing in the system yet recognises
that it has seen `evt_dup_demo` before. If handling meant “mark order paid” or “create refund”,
it would happen twice. That is what Redis locks and `UNIQUE(event_id)` will fix.

### Running API/worker on the host instead (debugging)
```powershell
.\tasks.ps1 up                 # infra (+ containers)
docker compose stop api worker # free the port / avoid two workers
.\tasks.ps1 run                # API on host (uses KAFKA_BOOTSTRAP_SERVERS from .env)
.\tasks.ps1 worker             # worker on host
```

---

## 7. What actually happened when we ran it (22 Dec, real output)

### 7.1 Stack up, topic created, worker joined the group

```text
> docker compose ps
api            running  Up 6 seconds (healthy)   0.0.0.0:8000->8000/tcp
postgres       running  Up 12 seconds (healthy)  0.0.0.0:55432->5432/tcp
redis          running  Up 11 seconds (healthy)  0.0.0.0:6379->6379/tcp
redpanda       running  Up 12 seconds (healthy)  0.0.0.0:19092->19092/tcp
redpanda-init  exited   Exited (0) 6 seconds ago
worker         running  Up 6 seconds

> docker compose exec redpanda rpk topic describe payment-events -p
PARTITION  LEADER  EPOCH  REPLICAS  LOG-START-OFFSET  HIGH-WATERMARK
0          0       1      [0]       0                 0
1          0       1      [0]       0                 0
2          0       1      [0]       0                 0

worker | Joined group 'payment-workers' (generation 1) ...
worker | Setting newly assigned partitions {payment-events-1, payment-events-2, payment-events-0}
worker | worker started topic=payment-events group=payment-workers bootstrap=redpanda:9092
```

One worker in the group ⇒ it owns all 3 partitions.

### 7.2 The duplicate: same `event_id`, sent twice

```text
> .\scripts\send_webhook.ps1 -EventId evt_dup_demo
-> 202 {"status":"accepted","event_id":"evt_dup_demo"}
> .\scripts\send_webhook.ps1 -EventId evt_dup_demo
-> 202 {"status":"accepted","event_id":"evt_dup_demo"}

api    | event published event_id=evt_dup_demo topic=payment-events partition=1 offset=0
api    | event published event_id=evt_dup_demo topic=payment-events partition=1 offset=1

worker | event handled event_id=evt_dup_demo type=payment.succeeded order_ref=ord_42 amount=1999 USD (minor units) partition=1 offset=0
worker | event handled event_id=evt_dup_demo type=payment.succeeded order_ref=ord_42 amount=1999 USD (minor units) partition=1 offset=1
```

- Same key ⇒ **same partition (1)**, **consecutive offsets (0, 1)**.
- The worker **handled it twice**. If “handled” meant *mark order paid* or *create refund*, it would
  have happened twice. **This is the bug the rest of the project fixes.**

### 7.3 Committed offsets and lag

```text
> docker compose exec redpanda rpk group describe payment-workers
GROUP        payment-workers
STATE        Stable
MEMBERS      1
TOTAL-LAG    0
TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
payment-events  0          -               0               -
payment-events  1          2               2               0
payment-events  2          -               0               -
```

Partition 1: last handled offset was **1**, committed offset is **2** (= next to read). Lag 0.
Partitions 0 and 2 have no messages, so nothing has been committed there (`-`).

### 7.4 Broker down ⇒ 503 … and a surprise

```text
> docker compose stop redpanda
> .\scripts\send_webhook.ps1 -EventId evt_while_down
-> 503                                   (elapsed: 5.4 s — the 5 s publish timeout)

api | ERROR payment_events.api webhook not accepted: queue unavailable event_id=evt_while_down
api | application.ports.EventPublishError: failed to publish evt_while_down: TimeoutError()
api | "POST /webhooks/payments HTTP/1.1" 503 Service Unavailable

> curl.exe -i ...   (same request, to see headers and body)
HTTP/1.1 503 Service Unavailable
retry-after: 5
content-type: application/json

{"detail":"event queue unavailable, retry later"}

> docker compose start redpanda
> .\scripts\send_webhook.ps1 -EventId evt_while_down     # provider retry
-> 202 {"status":"accepted","event_id":"evt_while_down"}
```

**Surprise:** the topic then contained **three** copies of `evt_while_down`, although only one
request got a 202:

```text
> docker compose exec redpanda rpk topic consume payment-events -p 0 -o start -n 3 -f "partition=%p offset=%o key=%k value=%v\n"
partition=0 offset=0 key=evt_while_down value={..."created_at":"2026-12-22T07:15:20+00:00"}   <- the first "503" request
partition=0 offset=1 key=evt_while_down value={..."created_at":"2026-12-22T07:16:00+00:00"}   <- the curl "503" request
partition=0 offset=2 key=evt_while_down value={..."created_at":"2026-12-22T07:15:51+00:00"}   <- the 202 retry
```

The two “503” requests were still sitting in the producer’s buffer and were delivered when the
broker came back (§3.11). In a **second** outage test later (`evt_outage_2` → 503), the message was
**not** delivered afterwards — the topic never contained it. Same code, different outcome: a
publish timeout really is “maybe”. 503 is still right; idempotent processing absorbs the copies.

### 7.5 Bug found: a rebalance crashed the worker

When the broker restarted, the consumer group **rebalanced**. The worker handled offset 0, its
commit was rejected, and the exception killed the process:

```text
worker | event handled event_id=evt_while_down ... partition=0 offset=0
worker | worker stopped
worker | aiokafka.errors.CommitFailedError: CommitFailedError: ('Commit cannot be completed since the group has already
worker |             rebalanced and assigned the partitions to another member. ...
> docker compose ps worker
worker exited Exited (1)

> rpk group describe payment-workers      # nobody consuming, lag growing
payment-events  0  CURRENT-OFFSET -   LOG-END-OFFSET 3   LAG 3
```

**Fixes** (commit `fix(worker): ...` and `build: ...`):
1. `consume_forever` catches `CommitFailedError`, logs
   `commit rejected after group rebalance ... message will be redelivered`, and keeps consuming.
   Regression test: `test_rejected_commit_after_rebalance_does_not_crash_the_loop`.
2. `restart: unless-stopped` on `api` and `worker` as a backstop for any other crash.

After restarting the fixed worker, it resumed from the **committed** offset of partition 0 — which
was still 0, because the crashed worker’s commit had been rejected — so offset 0 was **redelivered**:

```text
worker | worker started topic=payment-events group=payment-workers bootstrap=redpanda:9092
worker | event handled event_id=evt_while_down ... partition=0 offset=0     <- second time for offset 0
worker | event handled event_id=evt_while_down ... partition=0 offset=1
worker | event handled event_id=evt_while_down ... partition=0 offset=2
```

Count it: **one** logical payment (`evt_while_down`) had its effect **four times** — 2 copies from
ambiguous publishes, 1 from the provider’s retry, 1 from redelivery after a rejected commit. Every
one of those is normal behaviour of an at-least-once system.

Then the outage test was repeated with the fix in place:

```text
> docker compose stop redpanda ; send evt_outage_2 -> 503 ; docker compose start redpanda
> .\scripts\send_webhook.ps1 -EventId evt_after_outage
-> 202 {"status":"accepted","event_id":"evt_after_outage"}
worker | event handled event_id=evt_after_outage ... partition=0 offset=3
> docker compose ps worker ; docker inspect -f "restarts={{.RestartCount}}" payment-events-worker-1
worker running Up 43 seconds
restarts=0
```

The worker survived the broker outage without a restart. (In this second run the rebalance didn't
coincide with an in-flight commit, so the warning didn't fire; that path is covered by the unit test.)

### 7.6 Image build: pip kept, uv not needed

The build before the IDE crash looked stalled, so the plan was: run `docker compose build
--progress=plain`, and switch to a uv multi-stage build only if pip stalled > ~5 minutes.

```text
> docker compose build --progress=plain
[00:02] #11 [4/7] RUN ... pip install -r /tmp/requirements.txt
[00:02] #11 CACHED
[00:02] #13 naming to docker.io/library/payment-events:dev done
BUILD EXIT: 0
```

Every layer was `CACHED`: the earlier build had in fact finished; only the session died before
reporting it. A rebuild after a code change took ~8 s (only the `COPY src` + `pip install --no-deps .`
layers re-ran). No stall ⇒ no reason to change tools, so the Dockerfile still uses pip. The only
change was `PIP_ROOT_USER_ACTION=ignore` to silence an expected warning (we install as root at
build time; the app runs as the non-root `app` user). `docker build --check .` reports no warnings.
