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

---

## 7. Addendum: demo media, CI, and a "flaky test in CI"

**Demo media** is generated, not hand-recorded: VHS tapes in `docs/media/tapes/` run
inside a recording image on the compose network, Playwright takes the screenshots, and
`docs/media/record.ps1` rebuilds everything (`demo.gif` 0.06 MB, `demo.mp4` 2:02 / 0.6 MB).

**CI** (`.github/workflows/ci.yml`): two parallel jobs on `ubuntu-latest` (2 vCPU, 8 GB),
Python 3.12 via `astral-sh/setup-uv`:

* *Lint, types, unit tests*: `ruff check`, `ruff format --check`, `mypy --strict`, 205
  unit tests.
* *Integration tests*: 13 tests against real PostgreSQL, Redis and Redpanda containers
  (testcontainers on the runner's Docker) with `REQUIRE_DOCKER=1`. Without Docker, the
  conftest now **fails** instead of skipping, because a green run with 13 skipped tests
  proves nothing.

### 7.1 The "flaky test in CI" that wasn't in CI

**What was seen.** To check the CI job before trusting it, it was re-run locally in a fresh
Linux container (testcontainers through the Docker Desktop socket and
`host.docker.internal`). In about 60 full-suite runs there were 2 failures: once a raw
`TimeoutError` in `test_postgres_outage_is_retried_and_recovers_with_exactly_one_order`,
and once a setup error in a run that took ~60 s longer than normal. Neither traceback was
captured (the loop kept only the last lines), and neither failure came back in 50+
further runs, including runs capped at 2 CPUs with a CPU burner next to them.

**What CI actually showed.** The repo is private and `gh` isn't installed locally, so a
temporary `report` job used the workflow's own token to run `gh run list` and
`gh run view --log-failed` and pushed the output to a throwaway branch (`ci-debug`),
readable with plain `git fetch`. Result: **no CI run had ever failed.** A temporary
`flake-hunt` job ran the three timing-sensitive test files 20× on the runner, with the
*old* code: **20/20 green**; the outage test took 3.3–3.6 s every time.

**Lesson 1: get the evidence before fixing.** "Flaky in CI" was an assumption. The real
evidence said "flaky in one local setup, root cause not captured". Always keep the full
log of a failing run (`--tb=long`, log everything to a file) before you start looping.

**What was still worth changing.** Reading the tests for timing assumptions found four
places where a test depended on how fast the machine is, not on what the code does:

| Test | Assumption | Why it can fail on a slow machine | Now |
|---|---|---|---|
| `test_crash_after_commit` | `waited >= 1.0` (stopwatch) | The 3 s lease is taken during delivery 1. The stopwatch starts *after* delivery 1 and 3 queries, so a slow delivery 1 leaves less than 1 s of lease: the code is right, the test fails | A spy counts how often the redelivery found the lease **held**: `lease_seen_held >= 1` |
| `test_transient_db_outage` | Postgres serves queries right after `docker unpause` | The jittered delay before attempt 3 can be ~0 s, and timeouts are 1 s. If the thawed DB isn't answering yet, there is one more retry and `len(retry_sleeps) == 2` fails | After unpausing, `wait_until(postgres answers SELECT 1, timeout=30)` |
| `test_redis_lease` | `sleep(1.2)` outlasts a 1 s TTL | Only a 0.2 s margin, a guess | `wait_until(key no longer exists, timeout=10)` |

`tests/waiting.py` holds the helper: poll a condition with a generous deadline. That is as
fast as the machine allows, and it fails only if the condition never becomes true.

**Lesson 2: assert behaviour, not durations.** "It waited ≥ 1 s" was a stand-in for "it
saw the lease held and waited for it". Assert the real thing (a spy, a counter, a state)
and the test stops depending on the machine.

**Not done, on purpose:** no `skip`, no `xfail`, no blanket retry (`pytest-rerunfailures`).
Those hide a real race just as well as a fake one.

**How it was verified:**

* Local: the 3 changed files, **20/20** loops green in a Linux container.
* CI: `flake-hunt` ran the changed files 20× on the runner, and two consecutive full CI
  runs were green (§7.2).
* The temporary jobs and the `ci-debug` branch were removed afterwards.

### 7.2 CI runs (real results)

| Run | Commit | Code | Lint + types + unit | Integration | `flake-hunt` (3 files × 20) |
|---|---|---|---|---|---|
| #1 | `3090fd5` | first workflow | ✓ | ✓ | – |
| #2 | `a132cac` | old tests + temp jobs | ✓ | ✓ | ✓ 20/20 (old code) |
| #3 | `8128fae` | condition-based waits | ✓ | ✓ | ✓ 20/20 (new code) |
| #4 | `0445f00` | flake-hunt removed, README badge | ✓ | ✓ | – |

Runner: `ubuntu-latest`, 2 vCPU, 8 GB. The outage test took 3.3–3.6 s on it.

**Reading CI without `gh`.** The workflow's own `GITHUB_TOKEN` (with `actions: read`) can
run `gh run view --log-failed` *inside* CI; pushing the output to a scratch branch makes it
readable with an ordinary `git fetch`. It's a stopgap: installing `gh` and running
`gh auth login` is the normal way.

### 7.3 Bug #3: one partition, found by the demo video

The narrated video's simulation scene ran with `--scale worker=3` and drained at one
worker's speed (81 s). Prometheus, per instance: one worker processed **7,030**, the other
two **0**. `rpk topic list`: `payment-events  1 partition`.

Chain of events: Redpanda runs in `dev-container` mode, which **auto-creates topics**. On
Day 7 the broker was recreated with a new, empty volume (§2.4) while the API and worker
kept running. Their reconnect auto-created `payment-events` with the default of 1
partition, before `redpanda-init` ran. The init job only checked "does the topic exist?",
so it skipped it, on every later `up` too.

Why nothing noticed: with 1 worker, 1 partition behaves the same. Correctness never
depended on partitions; only scaling did.

Fix (compose `redpanda-init`): `rpk cluster config set auto_create_topics_enabled false`
(persisted in the volume), then "ensure" each topic: create it, or `rpk topic
add-partitions` up to the expected count. Adding partitions changes key → partition for
*future* events only; done on a drained topic (lag 0), nothing is reordered. The recorder
now waits for the consumer group (N members owning the partitions) instead of a fixed
sleep, which is the same lesson as §7.1.

**Lesson: "exists" is not "correct".** An idempotent setup step should check the
*properties* it relies on (partition count), not just presence.

