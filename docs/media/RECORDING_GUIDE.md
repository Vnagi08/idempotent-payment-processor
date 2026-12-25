# Recording guide: a 3-minute narrated walkthrough

A script for recording the project video yourself: what to have on screen, the exact
commands (PowerShell, from the repo root), and what to say. Timings add up to about
**3:00**. The words are a guide; say them in your own voice.

The silent, automated version is [demo.mp4](demo.mp4) (regenerate it with `record.ps1`).
This one adds the *why*.

---

## Before you record (5 minutes, not on camera)

```powershell
.\tasks.ps1 up                                   # whole stack, healthy
docker compose ps                                # all running
Invoke-RestMethod http://127.0.0.1:8000/health   # {"status":"ok"}
.\tasks.ps1 simulate --events 300                # warm-up: first run is slower
```

**Screen setup**
* Terminal: font 18+, dark theme, window ~1280×720, clear history (`Clear-Host`).
* Second tab or terminal, ready to show worker logs: `.\tasks.ps1 logs worker`.
* Browser tabs, already open: the GitHub README, and Prometheus at
  http://localhost:9090/graph with the query
  `sum by (layer) (rate(duplicates_skipped_total[30s]))` and range `5m`.
* Pick fresh ids for this take, e.g. `$id = "rec_" + (Get-Date -Format HHmmss)`.
* Tools: OBS Studio (free) or the Windows Snipping Tool's video mode. 1080p, 30 fps,
  microphone check. Close notifications.

---

## The script

### 0:00–0:20 — The problem (README on screen, top section)

> "Payment providers send webhooks *at least once*. If our reply is slow or lost, they
> retry, sometimes with several copies at the same moment. A naive handler turns every
> duplicate into a double payment. This project processes each payment event **exactly
> once in effect**, through duplicates, crashes and outages, and every one of those
> claims has a test."

### 0:20–0:45 — Architecture (scroll to the architecture diagram)

> "A FastAPI endpoint checks the HMAC signature on the raw body, validates the payload,
> and publishes to Kafka. It only answers 202 once Kafka has acknowledged the event. The
> key is the event id, so every copy of an event lands on the same partition. A worker
> takes a short Redis lease as a fast path, then writes the effect and a
> `processed_events` row in **one Postgres transaction**. A UNIQUE constraint on the
> event id is the real guarantee. The Kafka offset is committed only after a final
> outcome."

### 0:45–1:20 — Duplicate burst, live (terminal)

```powershell
$id = "rec_" + (Get-Date -Format HHmmss)
.\.venv\Scripts\python scripts\send_burst.py --event-id "evt_$id" --order-ref "ord_$id" --count 20
```

> "Here's a retry storm: the same webhook, twenty copies, all at once. All twenty get a
> 202, because the API's job is only to accept durably."

```powershell
docker compose logs --no-log-prefix --since 2m worker | Select-String "evt_$id`"" |
  ForEach-Object { $_.Line | ConvertFrom-Json } | Where-Object outcome | Group-Object message | Select-Object Count, Name
docker compose exec -T postgres psql -U payments -d payments -c "SELECT order_ref, status FROM orders WHERE order_ref = 'ord_$id'"
```

> "The worker processed it once and skipped nineteen duplicates at the Redis layer. In
> Postgres: exactly one order, paid."

### 1:20–2:05 — Failure and recovery, live (terminal; logs in the second tab)

```powershell
docker compose stop postgres
.\.venv\Scripts\python scripts\send_burst.py --event-id "evt_out_$id" --order-ref "ord_out_$id" --count 1
```

> "Now I stop the database and send a payment. The API still says 202: the event is
> safely in Kafka. In the worker log you can see it retrying with exponential backoff
> and jitter, without committing the offset."

*(switch to the log tab for ~8 seconds, then)*

```powershell
docker compose start postgres
```

> "Database back. The next retry succeeds: processed on a later attempt."

```powershell
docker compose exec -T postgres psql -U payments -d payments -c "SELECT order_ref, status FROM orders WHERE order_ref = 'ord_out_$id'"
```

> "One order. Nothing lost, nothing doubled. Permanent failures, like a second payment
> for an already-paid order or a malformed message, go to a dead-letter queue instead,
> and a message that keeps crashing the worker is parked there after five deliveries."

### 2:05–2:40 — At scale (terminal, then Prometheus tab)

```powershell
.\tasks.ps1 simulate --events 2000
```

> "The simulation sends two thousand webhooks: thirty percent duplicates, some fired
> concurrently, plus twenty-five deliberate rule violations. It waits for the worker to
> drain, then checks the database."

*(while it runs, switch to the Prometheus tab and refresh)*

> "Prometheus shows the duplicates being skipped as they arrive, almost all at the Redis
> layer."

*(back to the terminal when it finishes)*

> "Every valid payment became exactly one order, the violations are in the DLQ, and all
> six consistency checks pass. **PASS**."

### 2:40–3:00 — Close (README: results table, then the CI badge)

> "With ten thousand events, three workers cut the drain time from seventy seconds to
> nine. Per-message processing stays around ten milliseconds. Two hundred and eighteen
> tests, including integration tests against real Postgres, Redis and Redpanda, run in
> CI on every push. Thanks for watching. The README links the code and the day-by-day
> design notes."

---

## After recording

1. Trim the start and end; export MP4, 1080p.
2. Upload as **unlisted** on YouTube (or attach it to a GitHub release).
3. In `README.md`, point the `▶ Narrated walkthrough` link at the top to your recording
   (e.g. `https://youtu.be/<id>`) instead of the generated `docs/media/demo_narrated.mp4`,
   or add it next to it.
4. Commit: `docs: link the narrated walkthrough video`.

## If something goes wrong on camera

| Symptom | Fix |
|---|---|
| Burst shows an order that isn't new / a DLQ entry | You reused an id. Make a new `$id` |
| Simulation stops at "preflight failed" | The stack isn't up, or `DATABASE_URL` / `POSTGRES_PORT` don't match (default 55432) |
| Worker log is noisy | Filter it: `.\tasks.ps1 logs worker \| Select-String evt_out_` |
| Postgres "start" takes long | Wait for `docker compose ps postgres` to say healthy; the worker keeps retrying |
