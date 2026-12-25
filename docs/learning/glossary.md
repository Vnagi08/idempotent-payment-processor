# Glossary

Alphabetical. Each entry notes the day it was introduced.

**202 Accepted** — HTTP status meaning “request received and valid; processing will happen later”. We return it because real work happens asynchronously. *(Day 1)*

**401 Unauthorized** — HTTP status for missing/invalid credentials. We return it when the HMAC signature doesn’t verify. *(Day 1)*

**422 Unprocessable Entity** — HTTP status for a well-formed request whose content fails validation. We return it when an authenticated payload fails the Pydantic schema. *(Day 1)*

**503 Service Unavailable** — HTTP status meaning “temporary problem on our side, try again later”. We return it (with `Retry-After`) when Kafka won’t accept the event. *(Day 2)*

**ACID** — The four guarantees of a database transaction: Atomicity (all or nothing), Consistency (constraints hold), Isolation (concurrent transactions don’t see half-done work), Durability (committed data survives crashes). *(Day 4)*

**acks=all** — Producer setting: the broker acknowledges a write only after all in-sync replicas have it, so an acknowledged message survives a broker failure. *(Day 2)*

**Adapter** — Infrastructure code that implements a port using a concrete technology (e.g. `KafkaQueue` implements `EventQueue` with aiokafka). *(Day 2)*

**aiokafka** — asyncio-native Python client for Kafka (`AIOKafkaProducer`, `AIOKafkaConsumer`). *(Day 2)*

**Alembic** — SQLAlchemy’s migration tool. Each revision script has `upgrade()`/`downgrade()`; `alembic upgrade head` applies the ones not yet recorded in `alembic_version`. *(Day 4)*

**Ambiguous publish** — A publish that timed out: the message may or may not reach the broker later. The API must answer 503 (retry), accepting that this can create duplicates. *(Day 2)*

**App factory** — A function (`create_app()`) that builds and returns the app instead of creating it at import time; lets tests inject their own settings. *(Day 1)*

**asyncpg** — Fast asyncio PostgreSQL driver; SQLAlchemy uses it via `postgresql+asyncpg://…`. Chosen over psycopg 3 async, which can’t use Windows’ default event loop. *(Day 4)*

**At-least-once delivery** — Every message is processed one or more times: nothing is lost, but duplicates are possible. Comes from committing offsets *after* processing. *(Day 2)*

**At-most-once delivery** — Every message is processed zero or one times: no duplicates, but messages can be lost. Comes from committing offsets *before* processing. *(Day 2)*

**Atomic operation** — An operation that happens entirely or not at all, with no other operation able to run in the middle of it. Redis’s `SET … NX EX` is atomic because Redis executes commands one at a time. *(Day 3)*

**Auto commit** — Consumer mode where offsets are committed periodically in the background, regardless of whether processing finished. We turn it off. *(Day 2)*

**Backoff** — Waiting before retrying a failed operation, so a struggling dependency gets time to recover. Ours is exponential with full jitter. *(Day 5)*

**Bootstrap servers** — The broker address(es) a Kafka client contacts first to discover the cluster (`localhost:19092` on the host, `redpanda:9092` inside compose). *(Day 2)*

**Broker** — A Kafka server that stores partitions and serves producers and consumers. Redpanda runs one broker locally. *(Day 2)*

**Check-then-act** — The race-prone pattern “read a value, decide, then write” in separate steps (e.g. `GET` then `SET`); others can act in the gap. Fixed by an atomic operation. *(Day 3)*

**Clean Architecture** — Organising code in concentric layers (domain → application → infrastructure → interfaces) so business rules don’t depend on frameworks or I/O. *(Day 1)*

**CommitFailedError** — Raised when a consumer commits after its group has rebalanced; the commit is rejected and the message will be redelivered. Our worker logs it and keeps consuming. *(Day 2)*

**Committed offset** — The offset a consumer group has recorded as “next to read” for a partition; where consumption resumes after a restart or rebalance. *(Day 2)*

**Compare-and-delete** — Deleting a key only if it still holds the value you expect, in one atomic step (a Redis Lua script). Our lease release uses it so a worker never deletes another worker’s lease. *(Day 5)*

**Compose project name** — The prefix Docker Compose gives a stack’s containers, networks and volumes (`name:` in the file, overridden by `-p` / `COMPOSE_PROJECT_NAME`). A different name = a completely separate stack with its own empty volumes, which is how the fresh-clone check ran beside the real one. *(Day 7)*

**Constant-time comparison** — Comparing secrets in time that doesn’t depend on where they first differ (`hmac.compare_digest`), preventing timing attacks. *(Day 1)*

**Consumer** — A client that reads messages from topic partitions. Our worker is one. *(Day 2)*

**Consumer group** — Consumers sharing a `group_id`; each partition is assigned to exactly one member, so the group splits the work and shares committed offsets. Ours is `payment-workers`. *(Day 2)*

**Consumer lag** — Log-end offset minus committed offset for a partition: how many messages are waiting to be processed. Shown by `rpk group describe`. *(Day 2)*

**contextvars** — Python module for values that are local to the current asyncio task (or thread). Our `log_context()`/`annotate()` keep log fields in a `ContextVar`, so concurrent messages never see each other’s `event_id`. *(Day 6)*

**Correlation ID** — A field shared by every log line about one unit of work, so they can be found together: `request_id` in the API, `event_id` + `partition`/`offset` in the worker. *(Day 6)*

**Counter (metric)** — A metric that only goes up (and resets to 0 when the process restarts), e.g. `events_processed_total`. Read it with `rate()`/`increase()`, never raw. *(Day 6)*

**Crash loop** — A process that crashes on the same input every time it restarts. In a Kafka consumer the uncommitted message is redelivered, so it crashes again, forever. Our crash-loop guard breaks it after `MAX_DELIVERIES`. *(Day 6)*

**Dead marker** — The Redis value `dead` under `idem:{event_id}`, written after the event was durably published to the DLQ; redeliveries are skipped as `already dead-lettered`. *(Day 5)*

**Dead-letter queue (DLQ)** — A separate topic (`payment-events-dlq`) for messages that can never be processed. Holds the original bytes plus error headers, so they can be inspected and replayed instead of blocking the main topic. *(Day 5)*

**Degraded mode** — Keep working with reduced capability when a non-essential dependency fails. With Redis down we skip the fast path and let Postgres’ UNIQUE constraint decide, still exactly once, just more DB load. *(Day 6)*

**Delivery counter** — Redis key `deliveries:{event_id}` (INCR + EXPIRE) counting deliveries that did not reach an outcome. More than `MAX_DELIVERIES` → DLQ with `error_type=CrashLoop`. *(Day 6)*

**Dependency rule** — In Clean Architecture, source-code imports may only point inward; inner layers never import outer ones. *(Day 1)*

**Docker Compose** — Tool that starts several containers (here Postgres, Redis, Redpanda, api, worker) from one `docker-compose.yml`. *(Day 1)*

**Dockerfile** — Recipe for building a container image. Ours builds one image used by both the API and the worker. *(Day 2)*

**Domain error** — An exception representing a broken business rule (e.g. `RefundExceedsPaidAmountError`), independent of HTTP or database concerns. *(Day 1)*

**Done marker** — The Redis value `done` under `idem:{event_id}`, kept for the done TTL (7 days); any later copy of the event is skipped as a duplicate. *(Day 3)*

**Entity** — A domain object with an identity that persists while its state changes (e.g. `Order` identified by `order_ref`). *(Day 1)*

**Event ID** — The provider’s unique identifier for a webhook event (`event_id`); the key on which idempotency is built. *(Day 1)*

**Exactly-once effect** — The goal of this project: even if a message is *delivered* several times, its *effect* (an order paid, a refund recorded) happens once. Achieved by at-least-once delivery + idempotent processing. *(Day 2)*

**Exactly-once semantics (Kafka)** — Kafka’s transactional producer + read-committed consumers: exactly once *within Kafka* (topic to topic). It does not make a write to an outside database happen once, which is why we rely on an idempotent effect instead. *(Day 7)*

**Exponential backoff** — Retry delays that double each time up to a cap (`min(cap, base·2ⁿ⁻¹)`: 0.5, 1, 2, 4 … 15 s), backing off harder the longer a dependency stays down. *(Day 5)*

**Flaky test** — A test that passes or fails on the same code depending on timing, load or ordering. Usual cause: a wall-clock assumption (a fixed sleep, a stopwatch assert, "the container is ready now"). Fix it by waiting on a real condition with a deadline, never by skip/xfail/retry. *(Day 7)*

**Flush** — SQLAlchemy sending pending changes (INSERT/UPDATE) to the database *inside* the open transaction, without committing. We flush the `processed_events` insert immediately so a duplicate fails early. *(Day 4)*

**Four golden signals** — Latency, traffic, errors, saturation: the minimum to monitor for any service (Google SRE). For a consumer, lag is the key saturation signal. *(Day 6)*

**Fresh-clone check** — Cloning the published repo into an empty folder and following only its README/`.env.example` to a passing run. It finds the steps and files that work only on the author’s machine (ours found a port collision). *(Day 7)*

**Full jitter** — Choosing each retry delay uniformly at random in `[0, ceiling)`, so workers that failed together retry at different moments. *(Day 5)*

**Gauge** — A metric that can go up and down (queue depth, open connections). We have none on purpose: lag comes from Kafka offsets. *(Day 6)*

**Head-of-line blocking** — One message that can’t be processed holding up everything behind it, because a partition is consumed and committed in order. Avoided by dead-lettering poison messages. *(Day 5)*

**Healthcheck** — A command Docker runs periodically to decide whether a container is ready (e.g. `pg_isready`, `redis-cli ping`). *(Day 1)*

**Histogram (metric)** — Counts observations into cumulative buckets (`le`) plus `_sum` and `_count`. Buckets add up across replicas, so `histogram_quantile` gives a fleet-wide percentile. Ours: `processing_seconds{outcome}`. *(Day 6)*

**histogram_quantile** — PromQL function estimating a percentile from histogram buckets, interpolating linearly inside the bucket. So precision is limited by the bucket bounds. *(Day 6)*

**HMAC** — Hash-based Message Authentication Code: a hash of a message combined with a shared secret, proving the message came from a secret-holder and wasn’t altered. *(Day 1)*

**HMAC-SHA256** — HMAC using the SHA-256 hash function; our webhook signature algorithm. *(Day 1)*

**Idempotency** — The property that doing an operation many times has the same effect as doing it once; the core goal of this project. *(Day 1)*

**Idempotency key** — The value used to recognise repeats of the same operation. Ours is the provider’s `event_id`, stored in Redis as `idem:{event_id}`. *(Day 3)*

**Idempotent producer** — Kafka producer mode (`enable_idempotence=True`) where the broker discards duplicates caused by the producer’s *own* internal retries. Does not de-duplicate separate publishes of the same event. *(Day 2)*

**IntegrityError** — SQLAlchemy exception for a violated constraint (unique, check, foreign key). We map it to `DuplicateEventError` only when the constraint is `uq_processed_events_event_id`. *(Day 4)*

**Jitter** — Deliberate randomness added to retry delays to break up synchronised retries. *(Day 5)*

**Kafka** — A distributed, durable, append-only log used as a message queue. We use the Kafka API via Redpanda. *(Day 1)*

**Label cardinality** — The number of distinct values of a metric label. Each combination is a separate time series, so ids (`event_id`) must never be labels. *(Day 6)*

**Lease** — A lock that expires on its own. A worker holds `idem:{event_id} = processing` while applying the event; if it crashes, the lease runs out and another worker can take over. *(Day 3)*

**Lease token** — A random value stored in the lease (`processing:<token>`) that identifies one acquisition; proves ownership when releasing. *(Day 5)*

**Lease TTL** — How long a lease lasts (30 s by default). Longer than the slowest normal processing, shorter than Kafka’s poll interval. *(Day 3)*

**Lifespan** — FastAPI hook that runs code at app startup and shutdown; we start/stop the Kafka producer there. *(Day 2)*

**Lost update** — Two transactions read the same row, both modify it, and the second write overwrites the first (e.g. two refunds on one order). Prevented with `SELECT … FOR UPDATE`. *(Day 4)*

**Lua script (Redis)** — A small script Redis runs atomically, with no other command in between; used for compare-and-delete. *(Day 5)*

**Manual commit** — The consumer explicitly commits an offset (`consumer.commit(...)`) only after a message has been handled. *(Day 2)*

**Message headers (Kafka)** — Key/value metadata attached to a message alongside its value. Our dead letters carry `error_type`, `error_message`, `attempts`, original topic/partition/offset and `failed_at` in headers. *(Day 5)*

**Message key** — Optional bytes attached to a Kafka message; messages with the same key always go to the same partition. Ours is `event_id`. *(Day 2)*

**Migration** — A versioned, repeatable script that changes the database schema (and can undo it), so every environment reaches the same schema the same way. *(Day 4)*

**Minor units** — The smallest unit of a currency (cents for USD). Amounts are stored as integers of minor units to avoid floating-point errors. *(Day 1)*

**MIT License** — A short permissive open-source license: anyone may use, copy, modify and distribute the code, provided the copyright notice is kept; no warranty. *(Day 7)*

**mypy (strict)** — Static type checker; strict mode requires type hints everywhere and forbids implicit `Any`. *(Day 1)*

**Named volume** — Docker-managed storage that outlives its container: survives `docker compose down`, removed only by `down -v`. Postgres and (since Day 7) Redpanda keep their data in one. *(Day 7)*

**Naming convention (SQLAlchemy)** — Template for constraint names on `MetaData` (e.g. `uq_%(table_name)s_%(column_0_name)s`), giving stable names like `uq_processed_events_event_id` that code and migrations rely on. *(Day 4)*

**Offset** — A message’s sequential position within a partition (0, 1, 2, …). Never reused. *(Day 2)*

**Orphaned lease** — A lease left behind by a worker that crashed before finishing; nobody can process the event until it expires. *(Day 3)*

**Partition** — An ordered, append-only slice of a topic. Ordering is guaranteed only within a partition; partitions are the unit of parallelism. *(Day 2)*

**Percentile (p50 / p95 / p99)** — The value below which that share of observations fall. p99 = the slowest 1%. It shows tail latency and saturation that the average hides. *(Day 6)*

**Permanent error** — A failure that will repeat identically however often you retry (malformed payload, unknown type, broken business rule). Not retried; dead-lettered. Our base class: `PermanentError`. *(Day 5)*

**Poison message** — A message that can never be processed successfully (e.g. invalid JSON); retrying it forever would block its partition. Since Day 5 it is moved to the dead-letter queue and its offset committed. *(Day 2)*

**Poison pill** — A message that crashes the consumer every time it is processed (ours: an `order_ref` longer than the column). Unlike a poison message that fails cleanly, it takes the worker down with it. *(Day 6)*

**Port** — An interface the application layer defines for something it needs from outside (e.g. `EventQueue`); implemented by adapters. *(Day 2)*

**Port collision** — Two services wanting the same host port. On Windows it can be silent: Docker reports the port as published while a local service keeps answering, so clients reach the wrong server. Avoided by publishing Postgres on 55432. *(Day 7)*

**PostgreSQL** — Relational database; stores orders, refunds and `processed_events` and enforces `UNIQUE(event_id)` (from Day 4). *(Day 1)*

**Preflight check** — Verifying every dependency before starting expensive work, so a misconfiguration fails in seconds with a clear message. The simulation checks the API, our Postgres schema and the Kafka topic before sending anything. *(Day 7)*

**Producer** — A client that writes messages to a topic. Our API’s `KafkaQueue` wraps one. *(Day 2)*

**Prometheus** — Time-series database that *pulls* (scrapes) metrics from `/metrics` endpoints every few seconds; queried with PromQL. Ours scrapes the API and every worker replica. *(Day 6)*

**Protocol (typing)** — A Python type describing required methods (“structural typing”); any class with matching methods satisfies it, no inheritance needed. *(Day 2)*

**Pydantic** — Library that validates and parses data into typed models; used at the HTTP boundary. *(Day 1)*

**pydantic-settings** — Pydantic extension that loads typed configuration from environment variables and `.env` files. *(Day 1)*

**Race condition** — A bug whose outcome depends on the timing of concurrent operations (e.g. 50 workers all seeing “not processed yet”). *(Day 3)*

**Raw body** — The exact bytes of an HTTP request body, before any parsing. Signatures must be verified over it. *(Day 1)*

**Rebalance** — Redistribution of partitions among a consumer group’s members when one joins, leaves or dies. *(Day 2)*

**Redis** — In-memory key-value store; holds idempotency leases and done markers (from Day 3) — the fast path in front of Postgres. *(Day 1)*

**Redpanda** — A Kafka-API-compatible streaming platform that runs as a single container without ZooKeeper. *(Day 1)*

**Replay attack** — Re-sending a captured, legitimately signed request. A signature alone doesn’t stop it; idempotency and signed timestamps do. *(Day 1)*

**Repository** — An object that loads and saves domain objects behind a collection-like interface (`orders.get`, `orders.add`), hiding the database. Defined as a port, implemented with SQLAlchemy. *(Day 4)*

**Restart policy** — Docker setting (`restart: unless-stopped`) that restarts a container when its process exits; our worker then resumes from the committed offset. *(Day 2)*

**Retry storm** — Many clients retrying at once against a dependency that just recovered, overloading it again. Prevented by backoff with jitter and capped attempts. *(Day 5)*

**Retry-After** — HTTP response header telling the client how many seconds to wait before retrying. *(Day 2)*

**Rollback** — Ending a transaction by discarding all its changes, as if it never ran. Our unit of work rolls back on a duplicate, on a business-rule rejection, and on any exit without commit. *(Day 4)*

**ruff** — Fast Python linter and formatter (replaces flake8, isort, black, etc.). *(Day 1)*

**Saturation** — How “full” a resource is: CPU, connections, or for a queue consumer, lag. The golden signal that warns before latency explodes. *(Day 6)*

**Scrape** — One Prometheus pull of a target’s `/metrics` endpoint (every 5 s in our config). *(Day 6)*

**SecretStr** — Pydantic type that hides its value in `repr`/logs (`**********`); read it with `.get_secret_value()`. *(Day 1)*

**SELECT … FOR UPDATE** — A read that locks the selected rows until the transaction ends; other transactions that want to lock or change them wait. Used when loading an order. *(Day 4)*

**Service discovery (DNS)** — Finding scrape targets by resolving a name: Docker’s DNS returns one A record per `worker` replica, so `--scale worker=3` is picked up automatically. *(Day 6)*

**SET NX EX** — Redis command form `SET key value NX EX seconds`: write only if the key does Not eXist, with an EXpiry — an atomic “acquire with timeout”. *(Day 3)*

**Source of truth** — The one system whose answer wins when others disagree. For “was this event processed?” it is Postgres’s `UNIQUE(event_id)`; Redis is only a fast cache of that answer. *(Day 4)*

**SQLSTATE** — Postgres’s five-character error code; the first two characters are the class (`08` connection exception, `53` insufficient resources, `23` integrity violation). We use it to decide what is transient. *(Day 5)*

**Strict mode (Pydantic)** — Validation that refuses type coercion, e.g. `"1999"` or `19.99` is not accepted for an `int`. *(Day 1)*

**Structured logging** — Logging data (one JSON object per line with named fields) instead of sentences, so logs can be filtered and aggregated by field. *(Day 6)*

**Supervisor** — Code that restarts a crashed component. `run_supervised()` restarts the worker in-process with backoff and counts `worker_crashes_total`; Docker’s restart policy covers hard deaths. *(Day 6)*

**Tail latency** — The slow end of the latency distribution (p99, p99.9). It compounds across calls and is what unlucky users feel. *(Day 6)*

**testcontainers** — Library that starts real services (Postgres, Redis…) in throwaway Docker containers for tests and removes them afterwards. *(Day 4)*

**Thundering herd** — Many waiting processes woken at the same moment, all hitting the same resource together; with retries, the result of backoff *without* jitter. *(Day 5)*

**Timezone-aware datetime** — A datetime that carries a UTC offset (`2026-12-19T10:00:00Z`); unambiguous, unlike a naive datetime. *(Day 1)*

**Timing attack** — Recovering a secret by measuring how long comparisons take; defeated by constant-time comparison. *(Day 1)*

**Topic** — A named stream of messages in Kafka (ours: `payment-events`), split into partitions. *(Day 2)*

**Transaction** — A group of database statements applied as one unit: `BEGIN` … `COMMIT` (all take effect) or `ROLLBACK` (none do). *(Day 4)*

**Transactional outbox** — Writing an “event to publish” row in the same DB transaction as the business change, and publishing it afterwards from that table. It makes outgoing side effects as reliable as the commit itself. A next step for this project. *(Day 7)*

**Transient error** — A temporary failure of something outside the event (connection lost, timeout, server restarting) that may succeed if tried again later. Retried with backoff. Our base class: `TransientError`. *(Day 5)*

**TTL (time to live)** — How long a Redis key exists before it is deleted automatically (`EX` seconds; check with `TTL key`). *(Day 3)*

**Unique constraint** — A database rule that no two rows share a value in a column (`UNIQUE(event_id)`); enforced atomically, even for concurrent inserts. Our last line of defence against double processing. *(Day 4)*

**Unit of Work** — Pattern that groups the repositories changed by one operation and owns their single transaction: everything commits together or rolls back together (`SqlAlchemyUnitOfWork`). *(Day 4)*

**Use case** — Application-layer class representing one operation the system performs (e.g. `IngestWebhook`); orchestrates domain objects and ports. *(Day 2)*

**Value object** — An immutable domain object defined only by its values and compared by value (e.g. `Money`). *(Day 1)*

**Webhook** — An HTTP callback: the provider POSTs an event to our URL when something happens (e.g. `payment.succeeded`). *(Day 1)*

**Zombie worker** — A worker that seems dead (paused, partitioned) but resumes later and finishes its work after its lease expired and another worker took over — causing a double effect. Guarded against by the database on Day 4. *(Day 3)*
