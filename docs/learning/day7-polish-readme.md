# Day 7 — Final polish, fresh-clone check, README

The last build day. Nothing new in the pipeline: the job was to make the repository
**work for someone who isn't us**. That meant a green gate, a history with no secrets,
complete config docs, a license, and proof that a fresh clone passes from zero. Then the
README as the project's front page.

The fresh-clone check was not a formality. It found **two real bugs** that six days of
tests on this machine never could.

---

## 1. What we built / changed

| File | One line |
|---|---|
| `.env.example` | Documents every setting (added `DATABASE_POOL_SIZE`, `DATABASE_ECHO_SQL`, `IDEMPOTENCY_DELIVERY_COUNT_TTL_SECONDS`); Postgres host port **55432** |
| `docker-compose.yml` | Postgres default host port 55432; **named volume for Redpanda** (`redpanda-data`) |
| `src/infrastructure/config.py` | Default `DATABASE_URL` port 55432, in sync with compose |
| `scripts/simulate_duplicates.py` | **Preflight**: API `/health`, Postgres *with our schema*, Kafka topic, all checked before sending anything |
| `LICENSE` | MIT |
| `README.md` | Front page: problem, architecture + sequence diagrams, exactly-once layer by layer, 24-row failure table, real simulation results, observability, trade-offs, bugs found, limitations, how to run |
| `docs/learning/glossary.md` | + 8 Day 7 terms (135 total, alphabetical, all day-tagged) |

---

## 2. Key concepts

### 2.1 The fresh-clone check

Everything that "works on my machine" may depend on something the repo doesn't contain:
* an `.env` with values the example doesn't have
* a venv that's already installed
* a Docker volume with old data
* a port that happens to be free

The fresh-clone check removes all of that. It clones from **GitHub** (not from the local
folder), uses only `.env.example`, follows only the documented steps, and starts from
empty volumes.

```mermaid
flowchart TD
    A[stop the real stack<br/>docker compose down, data kept] --> B[git clone from GitHub<br/>into a temp folder]
    B --> C[copy .env.example to .env]
    C --> D["tasks.ps1 up<br/>with COMPOSE_PROJECT_NAME=pe-freshclone<br/>(own, empty volumes)"]
    D --> E[tasks.ps1 install]
    E --> F[tasks.ps1 simulate --events 2000]
    F -->|FAIL| G[fix in the real repo, commit, push]
    G --> H[tear down: down -v, delete temp folder]
    H --> B
    F -->|PASS| I[tear down: down -v, delete temp folder]
```

Two details that make it honest:
* **A separate Compose project name.** The compose file says `name: payment-events`.
  Running the clone under the same name would have reused the real `pgdata` volume, so it
  wouldn't have been "from zero", and `down -v` would have deleted real data.
  `COMPOSE_PROJECT_NAME=pe-freshclone` gives the clone its own containers, network and
  volumes.
* **Clone from the remote.** A local `git clone .` would include unpushed commits; the
  point is to test what a visitor actually gets.

### 2.2 Silent port collisions (bug #1)

`.env.example` published Postgres on host port **5432**. This machine runs a native
Windows PostgreSQL on 5432. What happened:

```
docker ps          pe-freshclone-postgres-1  0.0.0.0:5432->5432/tcp     <- "published"
listeners on 5432  0.0.0.0:5432  pid=5632 postgres                      <- only the Windows one
```

Docker Desktop reported the port as mapped, but its relay never got it, and **no error
appeared anywhere**. Inside the compose network everything was fine (containers use
`postgres:5432`). Every *host-side* tool, though (the simulation, `tasks.ps1 migrate`, a
local worker), silently connected to the **wrong Postgres**:

```
asyncpg.exceptions.InvalidPasswordError: password authentication failed for user "payments"
```

…and it surfaced only **at the very end** of the simulation, after all 2,000 webhooks had
been sent and drained.

**Fixes:**
1. Default host port **55432**: `.env.example`, compose default and the config default
   all agree. That's the same remap this machine used since Day 2, now the default for
   everyone.
2. **Preflight** (§2.3), so a mismatch costs 1 second, not a whole run.

### 2.3 Preflight checks

Check every dependency *before* the expensive part, and say what to do:

```
preflight failed - nothing was sent:
  Postgres: InvalidPasswordError('password authentication failed for user "payments"')
    DATABASE_URL must point at the compose Postgres (POSTGRES_PORT, default 55432).
    'password authentication failed' usually means another Postgres owns that port.
exit=1  took 1.3s
```

The Postgres check doesn't stop at "can I connect". It checks for **our schema**
(`to_regclass('public.processed_events')`). A collision with a Postgres that *happens* to
accept the credentials would otherwise pass the check and fail later.

### 2.4 Durable broker data (bug #2)

After the fresh-clone run, the real stack came back with all **13,954 orders** but
**`dead_letters: 0`**, down from 51. The DLQ topic's high watermark was 0.

Cause: `docker compose down` removes containers, and Redpanda had **no volume**, so its
data lived in the container's writable layer. Postgres had `pgdata`; Redpanda had
nothing. Every `down` silently deleted:
* all topics and messages, **including the DLQ**, which is the *only* copy of a parked
  event;
* the consumer group's committed offsets.

Fix: `redpanda-data:/var/lib/redpanda/data`. Verified:

```
before down:   {"orders":14159, ..., "dead_letters":5}
after down+up: {"orders":14159, ..., "dead_letters":5}
rpk group describe payment-workers  ->  TOTAL-LAG 0, committed offset 300 (nothing reprocessed)
```

The 51 earlier dead letters were not recoverable. They were all test events, and their
counts are recorded in the Day 5 and Day 6 notes.

Redis still has no volume, **on purpose**: correctness never depends on it (Day 6
degraded mode). The README lists the consequence as a limitation: `dead` markers don't
survive a Redis restart.

### 2.5 Secrets hygiene in git history

"Is `.env` in `.gitignore`?" is not enough. The question is whether a secret was **ever**
committed, because git history keeps it even after the file is deleted. What we checked:
* every path ever committed (`git log --all --name-only`): only `.env.example`, no keys or
  certificates, no `.venv` or caches;
* secret-looking patterns across all diffs (`git log --all -p`): only test secrets and the
  placeholder;
* the **actual value** of the local `WEBHOOK_SECRET`, searched in all history. It matched,
  and the match was `.env.example` itself: the local `.env` still uses the placeholder
  `change-me-to-a-long-random-string`. That's fine for development; a real deployment
  needs a real secret.

If a real secret *had* been found, deleting the file wouldn't help: **rotate the secret**
first, then rewrite history (e.g. `git filter-repo`) and force-push.

### 2.6 A README is for someone else

The learning notes are for the builder. The README is for a visitor who has two minutes:
what problem, why it's hard, how it's solved, proof that it works, and how to run it.
Principles applied:
* **Lead with the problem** ("duplicate webhooks → double payments") before any technology.
* **Proof over claims**: every failure scenario names its test, and the simulation output
  is the real one.
* **Present numbers honestly.** Processing latency (~11 ms p50) is the per-message cost.
  The 42–70 s end-to-end numbers are **backlog-driven** (a burst 3× faster than one worker
  drains), so they measure how far behind the workers fell, not how slow an event is. The
  scaling result is the **drain time, 70 s → 9 s**.
* **Limitations section**: single-node infrastructure, no CI (so the test badge is a static
  count, and it says so), no outbox, Redis without persistence. A reviewer trusts a
  project more when it says where it stops.

### 2.7 Validate diagrams, don't eyeball them

GitHub renders Mermaid, but a syntax error shows a red error box, not a diagram. We parsed
every ```` ```mermaid ```` block with Mermaid's own parser (`mermaid.parse` under Node +
jsdom, in a scratchpad folder). The README's sequence diagram **failed**: a `;` inside a
`Note` ends a statement in Mermaid. The other 13 diagrams in `docs/learning/` passed.

---

## 3. Design decisions (and rejected alternatives)

| Decision | Why | Rejected |
|---|---|---|
| Default Postgres host port 55432 | Collisions with a local Postgres are common and, on Windows, *silent* | Keep 5432 + a README warning (the failure gives no hint to read it) |
| Preflight checks schema, not just connectivity | A foreign Postgres could accept the credentials | "Can connect" only |
| Named volume for Redpanda | The DLQ is the only copy of a parked event; consumer offsets must survive restarts | Ephemeral broker (fine for a demo, wrong for a DLQ) |
| No volume for Redis | Correctness never depends on it; keeps "Redis is a cache" honest | Redis AOF (an option later, listed as a next step) |
| Fresh clone from GitHub, separate compose project | Tests what visitors get, without touching real data | Clone the local folder; reuse the project name |
| Static test badge, labelled as such | No CI yet; honesty over a green dot | A badge implying CI |
| MIT license | Short, permissive, standard for portfolio code | No license (legally means "all rights reserved") |

---

## 4. Common mistakes

1. **Testing only on the machine you built on.** Six days of green tests missed both of
   today's bugs. A fresh clone found them in minutes.
2. **Trusting `docker ps` port columns.** "Published" doesn't mean "yours". Check who is
   listening (`Get-NetTCPConnection -LocalPort 5432`).
3. **Failing at the end.** A run that discovers a bad config after 2 minutes of work wastes
   the 2 minutes. Preflight.
4. **Forgetting broker storage.** "My data is in Postgres" isn't enough when Kafka holds the
   DLQ and the offsets.
5. **Checking `.gitignore` instead of history.** A secret committed once stays in history.
6. **Leaving the license out.** Without one, nobody may legally reuse the code.
7. **Eyeballing Mermaid.** One `;` breaks a whole diagram on GitHub.
8. **README numbers without context.** "p99 = 70 s" reads as "slow" unless it's labelled as
   backlog under a burst.

---

## 5. Commands to run / verify

```powershell
# Gate
.\tasks.ps1 lint
.\tasks.ps1 test                                    # 218 passed (13 integration)

# Secrets: every path ever committed, and secret-looking strings in all history
git log --all --name-only --format="" | Sort-Object -Unique
git log --all -p | Select-String 'WEBHOOK_SECRET=|-----BEGIN|AKIA'

# Who really listens on a port
Get-NetTCPConnection -LocalPort 55432 -State Listen

# Fresh-clone check (separate project = separate, empty volumes)
docker compose down
git clone https://github.com/Vnagi08/idempotent-payment-processor.git $env:TEMP\fresh
cd $env:TEMP\fresh; Copy-Item .env.example .env
$env:COMPOSE_PROJECT_NAME = 'pe-freshclone'
.\tasks.ps1 up; .\tasks.ps1 install; .\tasks.ps1 simulate --events 2000
docker compose down -v; cd ~; Remove-Item -Recurse -Force $env:TEMP\fresh
Remove-Item Env:COMPOSE_PROJECT_NAME

# Broker data survives a restart
.\tasks.ps1 down; .\tasks.ps1 up
Invoke-RestMethod http://127.0.0.1:8000/stats       # dead_letters unchanged
```

---

## 6. What actually happened (25 Dec, real output)

**Gate:** ruff OK, mypy strict OK (42 files), **218 passed** (205 unit + 13 integration),
0 skipped.

**Fresh clone #1** (GitHub at `f839307`): `up` all healthy, `install` OK, then
`simulate --events 2000` failed with `InvalidPasswordError`, after sending and draining
everything (§2.2).

**Fixes**, committed and pushed: port 55432 + preflight (`4cd3117`, `e0204b7`).

**Fresh clone #2** (GitHub at `e0204b7`), empty stack (`/stats` all zeros):

```
preflight ok: API, Postgres (our schema), Kafka topic
plan sim_558a25 (seed 1552774178): 2,000 webhooks, 1,400 unique, 25 violations
 sent                     2,000   (305 req/s, 6.6s)
   API statuses        {202: 2000}  (503 retries: 0)
 drained in                14.5s after the last send
 processed                1,375
 duplicates skipped         600   (redis 600, db 0)
 DLQ (metric)                25   {'BusinessRuleViolationError': 25.0}
 worker processing time p50 10.9 ms   p95 23.8 ms   p99 25.0 ms
 DLQ (GET /stats)            25
 orders in DB             1,375
 consistency checks: 6/6 ok
 PASS: orders 1,375 == unique valid payments 1,375
```

Torn down with `down -v` (0 containers, 0 volumes left); temp folder deleted.

**Real stack after restart:** 13,954 orders intact, DLQ 0, which exposed bug #2 (§2.4).
After the volume fix: 5 dead letters survive `down` + `up`, and consumer lag is 0.

**Mermaid:** 2 README diagrams + 13 in the notes parse. One README semicolon was fixed.
