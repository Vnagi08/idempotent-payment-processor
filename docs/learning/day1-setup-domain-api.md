# Day 1 — Project setup, domain model, signed webhook API

> Goal of the day: a runnable skeleton with Clean Architecture layers, a pure domain model,
> and a FastAPI endpoint that **authenticates** (HMAC), **validates** (Pydantic) and
> **accepts** (202) payment webhooks. No queue yet — accepted events are only logged.

---

## 1. What we built

### Project skeleton
| File | What it does |
|---|---|
| `pyproject.toml` | Dependencies + config for ruff, mypy (strict) and pytest; makes the 4 layer folders under `src/` importable packages. |
| `.env.example` | Documents every environment variable; copied to the git-ignored `.env`. |
| `.gitignore` | Keeps `.env`, `.venv` and tool caches out of git. |
| `.gitattributes` | Normalises line endings (LF everywhere, CRLF for `.ps1`). |
| `docker-compose.yml` | Postgres, Redis, Redpanda with healthchecks (the app itself is not containerised yet). |
| `tasks.ps1` | Makefile replacement: `install`, `up`, `down`, `run`, `test`, `lint`. |
| `src/{domain,application,infrastructure,interfaces}/__init__.py` | The four layers; each docstring states what that layer may import. |

### Domain (`src/domain/`)
| File | What it does |
|---|---|
| `errors.py` | `DomainError` base + specific errors (`InvalidMoneyError`, `CurrencyMismatchError`, `InvalidOrderStateError`, `RefundExceedsPaidAmountError`). |
| `money.py` | `Money` value object: integer minor units + ISO currency; immutable; no negatives; same-currency arithmetic only. |
| `entities.py` | `EventType`, `PaymentEvent` (immutable fact, keyed by `event_id`), `Order` (pay/refund state machine), `Refund`. |

### Infrastructure & API
| File | What it does |
|---|---|
| `src/infrastructure/config.py` | `Settings` loaded from env vars / `.env` via pydantic-settings; `WEBHOOK_SECRET` is required and wrapped in `SecretStr`. |
| `src/interfaces/api/signature.py` | `compute_signature` / `verify_signature`: HMAC-SHA256 over raw bytes, constant-time compare. |
| `src/interfaces/api/schemas.py` | `PaymentWebhook` Pydantic model (the HTTP contract) + `to_domain()`; `AcceptedResponse`. |
| `src/interfaces/api/app.py` | `create_app()` factory: `GET /health`, `POST /webhooks/payments` → 401 / 422 / 202. |
| `scripts/send_webhook.ps1` | Signs and sends a test webhook; `-BadSignature` to see a 401. |

### Tests (`tests/`)
| File | What it covers |
|---|---|
| `conftest.py` | Fixtures: test secret, valid payload, `TestClient` built with test settings (ignores your `.env`). |
| `unit/test_money.py` | Money invariants, equality, immutability, arithmetic, currency mismatch. |
| `unit/test_signature.py` | Valid / tampered body / wrong secret / malformed headers / known test vector. |
| `unit/test_webhook_payload.py` | Every schema field's validation rules; mapping to the domain. |
| `unit/test_webhook_endpoint.py` | HTTP behaviour: 202, 401 (even for garbage), 422, `/health`. |
| `unit/test_architecture.py` | Fails if an inner layer imports an outer layer or a framework. |

---

## 2. Key concepts

### 2.1 Clean Architecture and the dependency rule

Code is split into rings. **Dependencies point inward only**: an inner ring never knows the outer
rings exist.

```mermaid
flowchart LR
    I["interfaces<br/>(FastAPI routes, later: Kafka worker)"] --> INF["infrastructure<br/>(config, later: Postgres, Redis, Kafka adapters)"]
    I --> A
    INF --> A["application<br/>(use cases + ports) — Day 2+"]
    A --> D["domain<br/>(Money, PaymentEvent, Order, Refund)"]
    INF --> D
    I --> D
```

**Example from our code**

- `interfaces/api/schemas.py` (outer) does `from domain.money import Money` and builds a
  `PaymentEvent` in `to_domain()`. ✅ Outer → inner.
- `domain/money.py` imports only `re`, `dataclasses` and `domain.errors`. It has no idea that
  FastAPI or Pydantic exist. ✅
- If `domain/entities.py` did `from pydantic import BaseModel`, `tests/unit/test_architecture.py`
  would fail. The rule is **enforced by a test**, not just by good intentions.

**Why it pays off:** the business rules (“a refund can’t exceed what was paid”) are the most
valuable and longest-lived code. Keeping them free of frameworks means we can swap HTTP for Kafka,
or Postgres for anything else, without touching them, and we can unit-test them in microseconds.

### 2.2 Value object vs entity

- **Value object** — defined only by its values, immutable, compared by value.
  `Money(1999, "USD") == Money(1999, "USD")` is `True`. You never “change” a Money; you create
  a new one (`a + b` returns a new object).
- **Entity** — has an identity that stays the same while its state changes.
  An `Order` with `order_ref="ord_42"` is the same order whether it is `PENDING` or `PAID`.

### 2.3 Money as integer minor units

`Money(1999, "USD")` means **$19.99**. Floats can’t represent most decimals exactly
(`0.1 + 0.2 == 0.30000000000000004`), and money errors must be zero. Integers in the smallest unit
(cents) are exact. The schema uses `Field(strict=True)` so `19.99` or `"1999"` are **rejected**
rather than silently coerced.

Python gotcha handled in `Money.__post_init__`: `True` is an `int` subclass, so
`Money(True, "USD")` would otherwise be “1 cent”. We reject `bool` explicitly.

### 2.4 HMAC signatures

The provider and we share a secret. For each webhook the provider computes
`HMAC-SHA256(secret, raw_body)` and sends it in `X-Signature: sha256=<hex>`. We recompute it over
the bytes we received; if they match, the body (a) came from someone who knows the secret and
(b) wasn’t modified in transit.

Two rules our code follows:
1. **Sign/verify the raw bytes**, not re-serialised JSON. `json.dumps(json.loads(body))` can change
   spacing and key order → different bytes → different HMAC. That is why the route calls
   `await request.body()` instead of declaring a Pydantic body parameter.
2. **Authenticate before parsing.** Unauthenticated input should cost us as little as possible and
   never reach the parser. Test `test_signature_checked_before_parsing` proves garbage gets 401,
   not 422.

### 2.5 Constant-time comparison

`a == b` on strings stops at the **first differing character**. An attacker can send many guesses
and measure tiny timing differences: a guess with the first 5 characters right takes slightly
longer to reject than one with 0 right. Repeating this recovers a valid signature character by
character — a **timing attack** — without ever learning the secret.

`hmac.compare_digest(expected, received)` always takes time proportional to the length,
regardless of where (or whether) they differ, so the timing leaks nothing.

```python
# signature.py
return hmac.compare_digest(expected.encode(), header_value.strip().encode())
```

### 2.6 Why 202 Accepted instead of 200 OK

- **200 OK** = “I processed your request; here is the result.”
- **202 Accepted** = “I validated and accepted your request; processing will happen later.”

Payment providers wait only a few seconds for a response and **retry** on timeout or 5xx. If we
did the real work (DB writes, locks) inside the request, slow responses would trigger retries —
which create the very duplicates we’re trying to survive. So the endpoint does only cheap,
synchronous checks (signature + schema), hands the event off, and returns 202 fast.

On Day 1 “hand off” is just a log line. From Day 2 onward it becomes “publish to Kafka”. Once we
return 202 we are promising the event won’t be lost — Kafka’s durability is what makes that
promise honest.

### 2.7 Request flow today

```mermaid
sequenceDiagram
    autonumber
    participant P as Payment provider
    participant API as FastAPI /webhooks/payments
    participant S as signature.py
    participant V as PaymentWebhook (Pydantic)
    participant L as Logger

    P->>API: POST raw JSON + X-Signature: sha256=…
    API->>API: body = await request.body()
    API->>S: verify_signature(secret, body, header)
    alt signature invalid / missing
        S-->>API: False
        API-->>P: 401 Unauthorized (body never parsed)
    else signature valid
        API->>V: model_validate_json(body)
        alt payload invalid
            V-->>API: ValidationError
            API-->>P: 422 Unprocessable Entity
        else payload valid
            V-->>API: PaymentWebhook → to_domain() → PaymentEvent
            API->>L: log "webhook accepted event_id=…"
            API-->>P: 202 Accepted {"status":"accepted","event_id":…}
        end
    end
```

### 2.8 Configuration from environment variables

`Settings(BaseSettings)` reads `WEBHOOK_SECRET` and `LOG_LEVEL` from the environment (or `.env`).
The app **refuses to start** without a secret of at least 16 characters, so a misconfigured
deployment fails at boot rather than silently accepting everything. `SecretStr` prints as
`**********`, so the secret can’t leak into logs or tracebacks.

### 2.9 App factory

`create_app(settings=None)` builds a fresh app. Production calls it with no arguments (settings come
from env); tests pass their own `Settings` with a known secret and `_env_file=None`, so tests never
depend on a developer’s local `.env`. Uvicorn runs it with `--factory`.

---

## 3. Design decisions (and rejected alternatives)

| Decision | Why | Rejected alternative |
|---|---|---|
| Layers are top-level packages under `src/` (`import domain`, not `import src.domain`) | Shorter imports; `src` layout prevents accidentally importing from the repo root. | A single `src` package — `src.` prefix everywhere adds noise. |
| Read raw body, then `model_validate_json` | Signature must be over exact bytes. | Declaring `webhook: PaymentWebhook` as a route parameter — FastAPI would parse before we can verify. |
| Signature check **before** validation | Don’t parse/allocate for unauthenticated input; don’t leak schema details to attackers. | Validate first — gives unauthenticated callers detailed 422 errors. |
| Integer minor units for amounts | Exact arithmetic. | `float` (inexact) or `Decimal` (exact, but providers already send integers; ints are simpler). |
| `strict=True` on `amount` | `19.99` must be an error, not silently truncated/coerced. | Pydantic lax mode — would accept `"1999"`. |
| `AwareDatetime` for `created_at` | A timestamp without a timezone is ambiguous. | Plain `datetime` — accepts naive times. |
| `extra="ignore"` on the payload | Providers add fields over time; that must not break us. | `extra="forbid"` — every provider change becomes an outage. |
| Domain `EventType` enum reused by the schema | One source of truth for valid event types. | Separate `Literal[...]` in the schema — two lists to keep in sync. |
| `Money` as a frozen dataclass, not Pydantic | Domain stays framework-free. | Pydantic model in the domain — violates the dependency rule. |
| App factory + injected `Settings` | Testable with a known secret; no global state. | Module-level `app = FastAPI()` reading env at import — tests fight over env vars. |
| `tasks.ps1` | `make` isn’t installed on Windows. | Makefile, `just`, `invoke` — extra tools to install. |
| Architecture rule as a pytest | Violations fail CI automatically. | `import-linter` — another dependency for the same result at this size. |
| Redpanda instead of Apache Kafka | Kafka-API compatible, one container, no ZooKeeper, fast startup. | Kafka + ZooKeeper/KRaft — heavier for local dev. |

---

## 4. Common mistakes and how this code avoids them

| Mistake | Consequence | How we avoid it |
|---|---|---|
| Comparing signatures with `==` | Timing attack can forge signatures. | `hmac.compare_digest`. |
| Verifying a signature over re-serialised JSON | Valid webhooks rejected (bytes differ). | Verify `await request.body()`. |
| Parsing before authenticating | Attackers can probe the schema / waste CPU. | 401 happens first; tested. |
| Using floats for money | Rounding errors in totals and refunds. | `Money.amount_minor: int`; strict schema. |
| Forgetting `bool` is an `int` | `True` accepted as 1 cent. | Explicit `bool` rejection in `Money`. |
| Naive datetimes | Wrong ordering across timezones. | `AwareDatetime` in the schema; check in `PaymentEvent`. |
| Hard-coding the secret | Leaks via git. | Env var; `.env` git-ignored; `SecretStr`. |
| Doing slow work before responding | Provider timeouts → retries → duplicates. | Only cheap checks, then 202. |
| Domain importing frameworks | Business rules tied to FastAPI/Pydantic. | Dependency rule + `test_architecture.py`. |
| Assuming the signature stops **replays** | A captured valid request can be re-sent; the signature is still valid. | Not solved by HMAC alone. Later days add idempotency on `event_id` (Redis lock + `UNIQUE(event_id)`), so a replayed event has no second effect. A signed timestamp with a tolerance window is the usual extra defence. |

---

## 5. Run and verify

```powershell
.\tasks.ps1 install      # first time: creates .venv (3.12 if installed, else 3.13) and .env
.\tasks.ps1 lint         # ruff check, ruff format --check, mypy strict -> all clean
.\tasks.ps1 test         # 62 passed

# Terminal 1
.\tasks.ps1 up           # postgres, redis, redpanda — waits until healthy
.\tasks.ps1 run          # API on http://127.0.0.1:8000 (auto-reload)

# Terminal 2
Invoke-RestMethod http://127.0.0.1:8000/health                # {"status":"ok"}
.\scripts\send_webhook.ps1 -EventId evt_demo_1                 # -> 202 {"status":"accepted",...}
.\scripts\send_webhook.ps1 -BadSignature                       # -> 401
```

Expected API log lines:

```
INFO payment_events.api webhook accepted event_id=evt_demo_1 type=payment.succeeded order_ref=ord_42 amount=1999 USD (minor units)
WARNING payment_events.api webhook rejected: invalid signature
```

Interactive docs: <http://127.0.0.1:8000/docs>.

**Port conflicts.** If something else already uses 8000 / 5432 / 6379 / 19092, put alternative ports
in `.env` (`POSTGRES_PORT=55432`, `REDIS_PORT=56379`, `KAFKA_PORT=29092`) and set
`$env:API_PORT='8001'` in **both** terminals (`tasks.ps1 run` and `send_webhook.ps1` both read it).

```powershell
.\tasks.ps1 down         # stop the containers
```
