# Learning notes — Idempotent Payment Event Processing System

Built one phase per day. Each day's notes cover what was built, key concepts with examples from
this codebase, design decisions and rejected alternatives, diagrams, common mistakes, and how to
run/verify.

| Day | Date | Notes | Topic |
|---|---|---|---|
| 1 | 19 Dec | [day1-setup-domain-api.md](day1-setup-domain-api.md) | Project skeleton, pure domain model (Money, entities), HMAC-signed webhook API returning 202 |
| 2 | 20–22 Dec | [day2-kafka.md](day2-kafka.md) | Kafka: EventQueue port + KafkaQueue adapter, 202/503, worker with manual commits, Docker, duplicate demo |

Reference: [glossary.md](glossary.md) — every term introduced, alphabetical.
