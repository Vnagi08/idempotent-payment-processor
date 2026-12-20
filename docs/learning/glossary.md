# Glossary

Alphabetical. Each entry notes the day it was introduced.

**202 Accepted** — HTTP status meaning “request received and valid; processing will happen later”. We return it because real work happens asynchronously. *(Day 1)*

**401 Unauthorized** — HTTP status for missing/invalid credentials. We return it when the HMAC signature doesn’t verify. *(Day 1)*

**422 Unprocessable Entity** — HTTP status for a well-formed request whose content fails validation. We return it when an authenticated payload fails the Pydantic schema. *(Day 1)*

**App factory** — A function (`create_app()`) that builds and returns the app instead of creating it at import time; lets tests inject their own settings. *(Day 1)*

**Clean Architecture** — Organising code in concentric layers (domain → application → infrastructure → interfaces) so business rules don’t depend on frameworks or I/O. *(Day 1)*

**Constant-time comparison** — Comparing secrets in time that doesn’t depend on where they first differ (`hmac.compare_digest`), preventing timing attacks. *(Day 1)*

**Dependency rule** — In Clean Architecture, source-code imports may only point inward; inner layers never import outer ones. *(Day 1)*

**Docker Compose** — Tool that starts several containers (here Postgres, Redis, Redpanda) from one `docker-compose.yml`. *(Day 1)*

**Domain error** — An exception representing a broken business rule (e.g. `RefundExceedsPaidAmountError`), independent of HTTP or database concerns. *(Day 1)*

**Entity** — A domain object with an identity that persists while its state changes (e.g. `Order` identified by `order_ref`). *(Day 1)*

**Event ID** — The provider’s unique identifier for a webhook event (`event_id`); the key on which idempotency is built. *(Day 1)*

**Healthcheck** — A command Docker runs periodically to decide whether a container is ready (e.g. `pg_isready`, `redis-cli ping`). *(Day 1)*

**HMAC** — Hash-based Message Authentication Code: a hash of a message combined with a shared secret, proving the message came from a secret-holder and wasn’t altered. *(Day 1)*

**HMAC-SHA256** — HMAC using the SHA-256 hash function; our webhook signature algorithm. *(Day 1)*

**Idempotency** — The property that doing an operation many times has the same effect as doing it once; the core goal of this project. *(Day 1)*

**Kafka** — A distributed, durable, append-only log used as a message queue. We use the Kafka API via Redpanda. *(Day 1)*

**Minor units** — The smallest unit of a currency (cents for USD). Amounts are stored as integers of minor units to avoid floating-point errors. *(Day 1)*

**mypy (strict)** — Static type checker; strict mode requires type hints everywhere and forbids implicit `Any`. *(Day 1)*

**PostgreSQL** — Relational database; will store orders/refunds and enforce `UNIQUE(event_id)`. *(Day 1)*

**Pydantic** — Library that validates and parses data into typed models; used at the HTTP boundary. *(Day 1)*

**pydantic-settings** — Pydantic extension that loads typed configuration from environment variables and `.env` files. *(Day 1)*

**Raw body** — The exact bytes of an HTTP request body, before any parsing. Signatures must be verified over it. *(Day 1)*

**Redis** — In-memory key-value store; will hold short-lived idempotency locks. *(Day 1)*

**Redpanda** — A Kafka-API-compatible streaming platform that runs as a single container without ZooKeeper. *(Day 1)*

**Replay attack** — Re-sending a captured, legitimately signed request. A signature alone doesn’t stop it; idempotency and signed timestamps do. *(Day 1)*

**ruff** — Fast Python linter and formatter (replaces flake8, isort, black, etc.). *(Day 1)*

**SecretStr** — Pydantic type that hides its value in `repr`/logs (`**********`); read it with `.get_secret_value()`. *(Day 1)*

**Strict mode (Pydantic)** — Validation that refuses type coercion, e.g. `"1999"` or `19.99` is not accepted for an `int`. *(Day 1)*

**Timezone-aware datetime** — A datetime that carries a UTC offset (`2026-12-19T10:00:00Z`); unambiguous, unlike a naive datetime. *(Day 1)*

**Timing attack** — Recovering a secret by measuring how long comparisons take; defeated by constant-time comparison. *(Day 1)*

**Value object** — An immutable domain object defined only by its values and compared by value (e.g. `Money`). *(Day 1)*

**Webhook** — An HTTP callback: the provider POSTs an event to our URL when something happens (e.g. `payment.succeeded`). *(Day 1)*
