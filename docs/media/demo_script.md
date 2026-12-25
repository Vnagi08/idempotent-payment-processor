# Narrated demo: script

The source of truth for [`demo_narrated.mp4`](demo_narrated.mp4). The build reads this
file. Each `- ` line under **Captions** becomes one subtitle **and** one spoken sentence,
and each scene lasts at least **Min**, or longer if its narration needs it.
Regenerate the video with `.\docs\media\narrated\record_narrated.ps1` (stack running).

Footage is real: scenes 3–6 are terminal recordings (VHS) of the running compose stack.
Scenes 1–2 and the cards are rendered from HTML. Numbers marked *measured earlier* come
from the README's simulation section; everything else is what the recording shows.

## Scene 1 · The problem

Footage: card problem
Min: 20

Captions:
- Payment providers send webhooks at least once, not exactly once.
- If a reply is slow or lost, they send the same event again, sometimes many copies at once.
- A naive handler turns every copy into another payment.
- This project applies each payment event exactly once, whatever arrives.

## Scene 2 · Architecture

Footage: card architecture
Min: 26

Captions:
- A FastAPI endpoint checks the signature and validates the payload.
- It answers 202 only after Kafka has stored the event, keyed by its event ID.
- A worker takes a short Redis lease as a fast duplicate check.
- Then it writes the order and the event ID in one Postgres transaction.
- A unique constraint on the event ID is the final guarantee.

## Scene 3 · Duplicate burst

Footage: tape n3_burst
Min: 26

Captions:
- Here is a retry storm: the same signed webhook, twenty times at once.
- The API accepts all twenty, because its job is only to store them safely.
- The worker processed the event once and skipped nineteen duplicates at the Redis layer.
- Postgres holds exactly one paid order.

## Scene 4 · Failure recovery

Footage: tape n4_recovery
Min: 36

Captions:
- Now the database goes down, and a payment arrives.
- The API still answers 202, because the event is safe in Kafka.
- The worker retries with exponential backoff and jitter, and does not commit the Kafka offset.
- About ten seconds later Postgres is back, and the next attempt succeeds.
- Exactly one order. Nothing lost, nothing doubled.

## Scene 5 · Ten thousand webhooks

Footage: tape n5_simulate, card scaling
Min: 40

Captions:
- The simulation sends ten thousand webhooks, with thirty percent duplicates and deliberate rule violations.
- Three workers drain the queue, then six consistency checks compare the database with what was sent.
- Every valid payment became exactly one order. Pass.
- Measured earlier, three workers cut the drain time from seventy seconds to nine.

## Scene 6 · Tests, metrics, wrap-up

Footage: tape n6_tests, card graphs, card closing
Min: 34

Captions:
- Two hundred and eighteen tests pass, including integration tests on real Postgres, Redis and Redpanda.
- GitHub Actions runs all of them on every push.
- Prometheus shows the duplicates being caught and the rule violations going to the dead-letter queue.
- The code and the design notes are on GitHub.
