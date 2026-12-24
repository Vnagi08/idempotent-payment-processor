# Learning notes — Idempotent Payment Event Processing System

Built one phase per day. Each day's notes cover what was built, key concepts with examples from
this codebase, design decisions and rejected alternatives, diagrams, common mistakes, and how to
run/verify.

| Day | Date | Notes | Topic |
|---|---|---|---|
| 1 | 19 Dec | [day1-setup-domain-api.md](day1-setup-domain-api.md) | Project skeleton, pure domain model (Money, entities), HMAC-signed webhook API returning 202 |
| 2 | 20–22 Dec | [day2-kafka.md](day2-kafka.md) | Kafka: EventQueue port + KafkaQueue adapter, 202/503, worker with manual commits, Docker, duplicate demo |
| 3 | 23 Dec | [day3-redis-idempotency.md](day3-redis-idempotency.md) | Redis idempotency: SET NX EX leases, done markers, ProcessPaymentEvent, race demo, duplicates processed once |
| 4 | 23 Dec | [day4-postgres-transactions.md](day4-postgres-transactions.md) | Postgres as source of truth: effect + `processed_events` in one transaction, `UNIQUE(event_id)`, Unit of Work, Alembic + migrate service, testcontainers, crash-after-commit test |
| 5 | 24 Dec | [day5-retries-dlq.md](day5-retries-dlq.md) | Transient vs permanent errors, exponential backoff with full jitter, dead-letter queue (commit only after the DLQ ack), lease tokens + compare-and-delete release, `read_dlq.py` |

Reference: [glossary.md](glossary.md) — every term introduced, alphabetical.
