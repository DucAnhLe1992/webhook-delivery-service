# Webhook Delivery Service

[![CI](https://github.com/DucAnhLe1992/webhook-delivery-service/actions/workflows/ci.yml/badge.svg)](https://github.com/DucAnhLe1992/webhook-delivery-service/actions/workflows/ci.yml)

A Python service that accepts events from authenticated producer apps and reliably delivers them
to a receiver as signed webhooks. Its first producer is
[CarRental](https://github.com/DucAnhLe1992/CarRental)'s backend, which records every booking
change in a transactional outbox and relays it here (milestone 6).

The focus is explicit, tested guarantees rather than the number of endpoints: what survives a
crash, what can be repeated, and what happens when the receiver is slow, down or answers with an
error.

**Stack:** Python 3.12 and 3.13, FastAPI, Pydantic, PostgreSQL, SQLAlchemy 2, Alembic,
[HTTPX2](https://github.com/pydantic/httpx2), pytest, mypy, Ruff, uv, Docker, GitHub Actions,
and Render and Neon to run it.

**How it was built:** one milestone at a time, with GitHub Copilot as a pair programmer, which is
why every commit names it as co-author. The four reviews behind milestones 4.1, 5.3.1, 5.4.1 and
5.4.2 were written by an AI assistant, Perplexity, not by people. Why each decision was made,
and the experiment that led to it, is in [How it was built](docs/MILESTONES.md). The claims below
that are not ordinary tests can be rerun with the scripts in
[Verifying the claims](#verifying-the-claims).

## Highlights

- **`202` means stored.** The API commits the event before it answers, and answers `503` with
  `Retry-After` when it cannot. Producers retry with the same `Idempotency-Key`, which is safe
  either way.
- **At least once, for about a day.** Retries back off with jitter and a cap, every attempt is
  recorded, and every attempt carries the same `webhook-id`, in the
  [Standard Webhooks](https://www.standardwebhooks.com) format, so receivers drop duplicates.
- **Crash recovery with fencing.** A dead worker's claim expires and another worker takes over; a
  claim token keeps a worker that was only frozen from overwriting the result.
- **Any number of workers.** `FOR UPDATE SKIP LOCKED` shares the queue without waiting. Race tests
  use real PostgreSQL locks, not timing.
- **Authenticated, isolated and signed.** Producers have revocable API keys, stored as hashes, and
  see only their own deliveries. Every webhook is signed, with secret rotation, and verifies with
  the specification's official Python and JavaScript libraries.
- **Every wait has a limit.** Connections, statements, lock waits, idle transactions, threads and
  dead networks are all bounded, and every new connection is checked for the limits, so a
  connection pooler that would drop them is refused.
- **Observable and repairable.** JSON logs follow each event by request and delivery ID; Prometheus
  metrics and tested alert rules show what is late; failed deliveries are replayed at a rate a
  recovering receiver can take. On the free deployment, which nothing can scrape, the metrics are
  off, and the logs, the API and SQL remain.
- **Deployed for free.** One Docker image on Render, the database on Neon, migrations run by CI
  before every deploy, a test that keeps every migration safe for the release still running, and a
  smoke test that follows an event all the way to the receiver.

## How it works

```mermaid
flowchart LR
    P[Producer] -->|"POST /deliveries with an API key"| API[API]
    API -->|"INSERT and COMMIT, then 202"| DB[(PostgreSQL)]
    W[Workers] -->|"claim, then record"| DB
    W -->|"signed POST with webhook-id"| R[Receiver]
    M[Prometheus] -.->|"scrape /metrics"| API
    M -.->|"scrape /metrics"| W
```

1. The **API** checks the producer's API key, validates the event, stores it as a `pending`
   delivery of that producer, commits, and answers `202`.
2. A **worker** claims the oldest due delivery in a short transaction. The claim opens an attempt
   and expires after `CLAIM_TIMEOUT_SECONDS`.
3. The worker signs the webhook, sends it with no transaction open, and reads only the status
   code.
4. It saves the result only if it still holds the claim. The delivery becomes `delivered`, goes
   back to `pending` with a growing delay, or becomes `failed`, which an operator can replay.

The API and the workers never call each other; PostgreSQL is their only connection. See
[ARCHITECTURE.md](ARCHITECTURE.md) for the data model, state machine, locking and design
decisions.

## Quick start

You need Python 3.12 or 3.13, [uv](https://docs.astral.sh/uv/) and Docker.

```bash
uv sync
docker compose up -d --wait   # PostgreSQL on localhost:5433
uv run alembic upgrade head   # create or update the tables
echo "WEBHOOK_SECRETS=$(uv run webhook-admin new-webhook-secret)" >> .env   # to sign webhooks
API_KEY=$(uv run webhook-admin create-producer carrental)   # printed once, so keep it
```

Start each process in its own terminal:

```bash
uv run webhook-receiver         # a test receiver on :9000
uv run webhook-api --reload     # the API on :8000, its metrics on :8001
uv run webhook-worker           # a worker, its metrics on :8002; start more to share the work
```

Or run them all in containers, built from the `Dockerfile`, with
`docker compose --profile app up -d --build`, and add `--profile observability` for Prometheus
with the alert rules.

Submit an event:

```bash
curl -i -X POST http://127.0.0.1:8000/deliveries \
  -H "Authorization: Bearer $API_KEY" \
  -H 'content-type: application/json' \
  -H 'Idempotency-Key: booking-42-confirmed' \
  -d '{"event_type": "booking.confirmed", "data": {"booking_id": 42, "car_id": 7}}'
```

```http
HTTP/1.1 202 Accepted
location: /deliveries/73731487-6839-4966-b9b2-9b2a1a83054c

{"delivery_id":"73731487-6839-4966-b9b2-9b2a1a83054c","status":"pending"}
```

Then follow it with `curl -H "Authorization: Bearer $API_KEY" http://127.0.0.1:8000/deliveries/<delivery_id>`,
which shows its status and every attempt. The test receiver logs each webhook after checking its
signature, `curl http://127.0.0.1:8000/ready` tells whether the API can serve requests, and
interactive API docs are at http://127.0.0.1:8000/docs.

### See the guarantees in action

`uv run python dev/demo.py` starts its own receiver, API and worker against a separate
`webhooks_demo` database and plays seven scenes in about 35 seconds: a repeated request, a
receiver that is down, an answer that comes too late, a worker killed in the middle of a delivery,
two producers and an attacker testing the trust checks, a frozen transaction meeting the limits,
and a backlog and a replay seen through the metrics. Two of them, shortened:

```text
Scene 4: a worker dies in the middle of a delivery
    22:51:43  receiver  380f255b processed (first time) type=booking.confirmed producer=carrental
  Killed the worker while it was waiting for the receiver's answer.
  The delivery is processing, and attempt 1 has no result: nobody is left to save it.
  Started a new worker.
    22:51:49  receiver  380f255b processed (DUPLICATE) type=booking.confirmed producer=carrental
    22:51:49  worker-2  380f255b attempt 2: delivered (HTTP 200, 2 ms)
  GET /deliveries/380f255b: delivered
    attempt 1  + 0.0 s  retryable_failure  claim_expired
    attempt 2  + 6.1 s  delivered          HTTP 200

Scene 7: watching the service, and repairing what failed
  Stopped the worker.
  Submitted 3 events and waited 2 seconds. The API's metrics:
    webhooks_queue_due 3.0
    webhooks_queue_oldest_due_seconds 2.055072
  ...
    00:14:16  receiver  00546942 -> 400 (mode=reject, not processed)
    00:14:16  worker-2  00546942 attempt 1: failed permanently (HTTP 400)
    webhooks_deliveries{status="failed"} 1.0
  The receiver's team fixes the bug, and an operator sends the delivery again:
    $ webhook-admin replay 00546942
    Replayed 1 delivery. Workers send each again, with up to MAX_ATTEMPTS new attempts.
    00:14:17  worker-2  00546942 attempt 2: delivered (HTTP 200, 1 ms)
  GET /deliveries/00546942: delivered
    attempt 1  + 0.0 s  permanent_failure  HTTP 400
    attempt 2  + 0.6 s  delivered          HTTP 200
```

## Deployment

The service runs on free plans: the API and a worker in one container on a Render web service,
the database on Neon, and a test receiver on a second Render web service. `render.yaml` describes
both services, and GitHub Actions migrates the database before Render deploys each commit. Free
services sleep after 15 minutes without a request, so a retry waits for the next request to wake
the service. [DEPLOYMENT.md](docs/DEPLOYMENT.md) is the runbook: the first deployment step by step,
how changes are deployed, operations, rollback and troubleshooting.

## API

Both `/deliveries` endpoints need the producer's API key, as `Authorization: Bearer <key>`.

| Request | Answers |
|---|---|
| `POST /deliveries` | `202` stored (or replayed, with `Idempotent-Replayed: true`), `401` missing or invalid API key, `409` key reused for different content, `413` body larger than `MAX_EVENT_BYTES`, `422` invalid request, `503` storage unavailable or too busy, so whether it was stored is unknown: retry with the same key; or too many requests in progress, so it was not read |
| `GET /deliveries/{id}` | `200` with the status and every attempt, `401` missing or invalid API key, `404` unknown ID or another producer's delivery, `422` malformed ID, `503` storage unavailable or too busy |
| `GET /health` | Liveness: `200` while the API process is up. It does not use the database. |
| `GET /ready` | Readiness: `200` when the database can be reached and its schema is recent enough, `503` with the reason otherwise |

Every answer carries an `X-Request-ID` header: the caller's own, if it sent a usable one, or a new
one. Every log line about the request carries it too.

The receiver gets one `POST` per attempt:

```http
POST /webhooks
content-type: application/json
webhook-id: 73731487-6839-4966-b9b2-9b2a1a83054c
webhook-timestamp: 1795476541
webhook-signature: v1,lPzexW1LHchpWqMHICUwhzcH5Jo2FsZLjKP5xfY7g8E=

{"type":"booking.confirmed","producer":"carrental","timestamp":"2026-11-23T23:28:50.230425Z","data":{"car_id":7,"booking_id":42}}
```

The receiver checks `webhook-signature` with the secret it shares with the workers, using any
Standard Webhooks library or the tested TypeScript and Python examples in the
[user manual](docs/USER_MANUAL.md#checking-signatures).

| Receiver answers | The delivery |
|---|---|
| 2xx | becomes `delivered` |
| 5xx, 408 or 429, a timeout, or a refused or dropped connection | is retried later, or becomes `failed` when no attempts are left |
| Another 4xx, or a 3xx (redirects are never followed) | becomes `failed` at once |

Only the status code counts. The worker closes the connection without reading the response body.

The [user manual](docs/USER_MANUAL.md) covers every response, how producers should react, and
how receivers should answer and drop duplicates.

## Guarantees

1. **Durable acceptance:** `202` is sent only after the commit is confirmed. A `503` or a lost
   answer means the outcome is unknown, and retrying with the same `Idempotency-Key` is safe
   either way.
2. **At least once, within the retry window:** every accepted delivery is attempted until it is
   delivered, rejected or out of attempts. Duplicates are possible, and recognizable by
   `webhook-id`.
3. **Idempotent submission:** the same `Idempotency-Key` with the same content stores one
   delivery, even when the requests arrive at the same moment, for at least
   `IDEMPOTENCY_WINDOW_DAYS`.
4. **Crash recovery:** a delivery held by a dead worker is retried after `CLAIM_TIMEOUT_SECONDS`.
   Once another worker has taken it over, the old worker cannot change anything in the database.
   It cannot recall a request it already sent, though, so the receiver may get both.
5. **Bounded retries:** at most `MAX_ATTEMPTS` attempts. With the defaults, the last one comes
   about a day after the first.
6. **No ordering guarantee:** a retried event can arrive after a newer one. A producer can number
   its events, as CarRental does, so a receiver keeps the newest.
7. **Authenticity:** every webhook is signed over its ID, timestamp and body. A receiver that
   checks the signature, the timestamp and the ID accepts genuine webhooks, and refuses forged,
   changed and replayed ones.
8. **Isolation:** a producer can read only its own deliveries, and its idempotency keys cannot
   collide with another producer's.
9. **Bounded waits:** every wait on the database has a limit, and running out of one gives a
   `503` or a retry, never a hang. The one exception, a query already sent to a database that
   freezes while its network keeps answering, is documented.
10. **Replays keep identity:** only failed deliveries are replayed, and a replayed delivery keeps
    its `webhook-id` and its history, with a new set of attempts.

On Render's free plan, these hold with one difference in timing. The service sleeps after 15
minutes without a request, and a sleeping worker sends nothing, so retries (5) and takeovers (4)
that fall due meanwhile wait for the next request to wake it. Attempts are counted only when they
are made, so sleeping fails nothing sooner; it only stretches the window, and the last attempt can
come well over a day after the first. See [Deployment](#deployment).

How each failure is handled, from a crashed API to a frozen worker, is listed in
[ARCHITECTURE.md](ARCHITECTURE.md#guarantees-and-failure-modes), and what the security model does
and does not cover in [its security section](ARCHITECTURE.md#security-model). Every wait and its
limit are in [Bounded waits](ARCHITECTURE.md#bounded-waits), and what is logged and measured, and
why, in [Observability](ARCHITECTURE.md#observability).

## Configuration

Set environment variables, or copy `.env.example` to `.env`. The ones to know first:

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgresql+psycopg://webhooks:webhooks@localhost:5433/webhooks` | PostgreSQL, through a direct connection: every process refuses a pooler that cannot keep the database limits. |
| `WEBHOOK_SECRETS` | none | Secrets to sign webhooks with, separated by spaces (two during a rotation). `uv run webhook-admin new-webhook-secret` makes one. The worker does not start without one. |
| `RECEIVER_URL` | `http://127.0.0.1:9000/webhooks` | The only destination. Producers cannot choose a URL. |
| `MAX_ATTEMPTS`, `RETRY_BASE_DELAY_SECONDS`, `RETRY_MAX_DELAY_SECONDS` | `33`, `10`, `3600` | Attempts per delivery, and waits doubling from 10 seconds to an hour: about a day of retries. |
| `LOG_FORMAT` | `text` | `text` for people, or `json`: one object per line, with fields such as `delivery_id` and `request_id`. |
| `METRICS_HOST`, `API_METRICS_PORT`, `WORKER_METRICS_PORT` | `127.0.0.1`, `8001`, `8002` | Where `/metrics` is served, never on the API's own port; `0` turns it off. |

Every setting, with what it bounds and how to choose it, is in the
[configuration reference](docs/USER_MANUAL.md#7-configuration-reference).

## Development

```bash
docker compose up -d --wait
uv run pytest              # all tests; integration tests need PostgreSQL
uv run pytest tests/unit   # only the tests that need no database
uv run ruff check .        # lint
uv run ruff format .       # format
uv run mypy                # type check, strict
uv run python dev/demo.py  # the seven scenes, with real processes
```

Integration tests create a `webhooks_test` database on the same server, run the real migrations
on it, and connect with the service's own database limits. Set `TEST_DATABASE_URL` to use another
one. The tests delete all data in it, so they refuse a database whose name does not end in
`_test`, or the one `DATABASE_URL` names.

After changing `models.py`, generate and review a migration. During a deploy the previous release
keeps running against the migrated database, so a migration may only add: drop, rename or tighten
in a later release, once nothing running needs the old shape. `tests/unit/test_migrations.py`
fails on a migration that does it without saying why it is safe. It finds migrations as Alembic
does, whatever their files are called; `--rev-id` keeps them numbered like the others.

```bash
uv run alembic revision --autogenerate --rev-id 0006 -m "describe the change"
uv run alembic upgrade head
uv run alembic check   # fails if models.py and the migrations disagree
```

CI runs Ruff, the format check, mypy, the migrations, `alembic check` and all tests against a
PostgreSQL service, on Python 3.12 and 3.13; the alert-rule tests; the JavaScript interoperability
check; a vulnerability audit of the runtime packages; and the image's end-to-end smoke test. On
`main`, once all of them pass, it migrates the production database, and Render deploys. Actions and
images are pinned, and Dependabot proposes updates.

### Verifying the claims

Some claims in these documents are not ordinary tests. Each has a script, so you need not take
them on trust:

| Claim | Script | In CI |
|---|---|---|
| Removing any of 121 safeguards makes a test fail | `dev/mutations.py`, about 6 minutes | A manual workflow, "Mutations" |
| The official Standard Webhooks libraries, Python and JavaScript, accept the webhooks and refuse altered ones | `tests/unit/test_signing_interop.py`, `dev/interop/` | On every push |
| The alert rules fire when they should, and only then | `deploy/prometheus/alerts_test.yml` | On every push |
| The image delivers an event end to end, to a receiver that confirms it | `deploy/smoke_test.py`, against Compose or a deployment | On every push |
| A connection pooler that refuses or drops the database limits stops every process, with the fix in the message | `dev/probes/pooler.py`, Docker, about 15 seconds | No |
| A dead network is noticed in about 25 seconds, and a frozen database is not noticed at all | `dev/probes/dead_connections.py`, Docker, about 2 minutes | No |

```bash
uv run python dev/mutations.py                     # all; or name some: dev/mutations.py replay
npm ci --prefix dev/interop && uv run python dev/interop/cases.py | node dev/interop/verify.mjs
docker run --rm -v "$PWD/deploy/prometheus:/etc/prometheus:ro" --entrypoint promtool \
  prom/prometheus:v3.16.0 test rules /etc/prometheus/alerts_test.yml
uv run python dev/probes/pooler.py
uv run python dev/probes/dead_connections.py
```

## Project layout

```text
src/webhook_service/
  main.py                       API app: settings check, logging and metrics at startup, 503 when storage is down
  server.py                     the webhook-api command: Uvicorn with the service's logging, on $PORT
  api_and_worker.py             the webhook-api-and-worker command: the API and a worker in one container
  receiver.py                   the webhook-receiver command: a test receiver that checks signatures
  logs.py                       text and JSON log formats, and the request ID in every line
  metrics.py                    the metrics server, on a port of its own
  config.py                     settings from the environment, never echoed in errors
  db.py                         database engine with a limit on every wait, checked on every connection
  schema.py                     the schema revision the code needs, and the check for it
  domain.py                     delivery states and attempt outcomes, shared by every layer
  models.py                     producers, api_keys, deliveries and delivery_attempts tables
  schemas.py                    request, response and webhook message models
  services/delivery_service.py  create (idempotent), read, claim, record, replay and purge; owns the transactions
  services/producer_service.py  producers and API keys: create, hash, look up, revoke
  api/dependencies.py           the database session and the producer behind the API key
  api/body_limit.py             413 for bodies over MAX_EVENT_BYTES, before they are read
  api/concurrency_limit.py      503 at once beyond MAX_CONCURRENT_REQUESTS requests in progress
  api/observe.py                a request ID, a log line and metrics for every request
  api/metrics.py                the API's metrics, and the queue read from the database
  api/deliveries.py             POST and GET /deliveries, scoped to the producer
  api/health.py                 /health for liveness and /ready for readiness
  worker/main.py                the worker loop: wait for the database, then claim, send, record
  worker/metrics.py             the worker's metrics: attempts, outcomes, latency, errors
  sender.py                     signs and sends one attempt, classifies it by status code
  signing.py                    Standard Webhooks signatures: sign, verify, secrets
  retry.py                      growing, capped, randomized retry delays
  admin.py                      webhook-admin: producers, keys, secrets, replay and purge
alembic/versions/               database migrations
Dockerfile, .dockerignore       the image: every command, no source tree, not root
compose.yaml                    PostgreSQL; the app and observability profiles
render.yaml                     the Render Blueprint: the service and the test receiver
deploy/smoke_test.py            submits an event and follows it to the receiver
deploy/prometheus/              Prometheus configuration, alert rules, and promtool tests for them
dev/demo.py                     scripted demonstration with real processes
dev/mutations.py                removes each safeguard in turn and checks that a test notices
dev/interop/                    checks the webhooks with the official JavaScript library
dev/probes/                     a dead network, a frozen database, and connection poolers
tests/unit/                     tests that need no database, including real-HTTP and real-process tests
tests/integration/              tests against real PostgreSQL, including race tests
docs/                           user manual, deployment runbook and build history
```

## Documentation

| Document | What it covers |
|---|---|
| [User manual](docs/USER_MANUAL.md) | Running the service, submitting and tracking events, receiving webhooks, how a delivery flows step by step, configuration, logs, metrics and alerts, replaying, retention and troubleshooting. |
| [Deployment](docs/DEPLOYMENT.md) | Running it on Render and Neon for free: the first deployment, how changes are deployed, operations, rollback and troubleshooting. |
| [Architecture](ARCHITECTURE.md) | Components, data model, state machine, sequence diagrams, locking, retry policy, bounded waits, observability, replay and retention, deployment, security model, failure modes and design decisions. |
| [How it was built](docs/MILESTONES.md) | The milestones, the experiments that motivated each one, and what they taught. |

## Status

Milestones 1 to 6 are done, and each is tagged (`milestone-1` to `milestone-6`). The service's
features are frozen since milestone 5; milestone 6 changed CarRental, not the service.

- [x] **1. Send it now.** Direct delivery during the request, to learn what can go wrong.
- [x] **2. Store before acknowledging.** `202` only after commit, `503` otherwise.
- [x] **3. A separate worker.** Claims, sends, records and retries, independently of the API.
- [x] **4. Reliability.** Expiring claims with fencing tokens, attempt history, backoff and
  limits, `Idempotency-Key`, and `SKIP LOCKED` for several workers.
- [x] **4.1. Tighter guarantees.** After a review by Perplexity, an AI assistant: honest `503`
  answers, a sender that reads only the status code, a worker no answer can crash, a hard retry
  cap, a guarded test database, more race tests, and the demo.
- [x] **5.1. Trust.** Producers with hashed, revocable API keys; deliveries and idempotency keys
  scoped per producer; an event size limit; signed webhooks with secret rotation.
- [x] **5.2. Bounded waits.** A limit on every database wait, migrations that give up on a lock,
  TCP keepalives, `/ready` next to `/health`, and a worker that checks the schema at startup.
- [x] **5.3. Observability and operations.** Structured logs, Prometheus metrics with the queue's
  age read from the database, tested alert rules, replays and purges.
- [x] **5.3.1. Review fixes.** After a second AI review: about a day of retries, replays at a
  rate, an idempotency window, and scripts that rerun every check.
- [x] **5.4. Deployment.** A Docker image and a Render Blueprint on free plans, migrations by CI
  before each deploy, a check that every connection has the database limits, a limit on requests
  in progress, a public-safe test receiver, a smoke test, and type checking, a dependency audit
  and pinned actions in CI.
- [x] **5.4.1. Review fixes.** After a third AI review: a test that keeps every migration safe for
  the release still running, tests on Python 3.12 and 3.13, a visible warning when production was
  not migrated, and documents that match what the free plans deliver.
- [x] **5.4.2. Last review fixes.** After a fourth AI review, and the first deployment: a
  migration test that finds every migration and reads the functions `upgrade()` calls, a smoke
  test that rides out a restart, and settings that never print the database password.
- [x] **6. CarRental, the first producer.** CarRental's backend records every booking change in a
  transactional outbox, in the same transaction as the change, and a relay sends it here with the
  event's id as the `Idempotency-Key`
  ([CarRental#1](https://github.com/DucAnhLe1992/CarRental/pull/1)). Friendster may follow.

Known limitations: one receiver with one set of secrets, no rate limits per producer, API keys that
never expire, idempotency keys remembered only for a window, no pause for a receiver that is down,
no hard deadline for a whole attempt, no limit on a query already sent to a frozen database, metrics
without authentication, no ordering guarantee, and, on the free plans, a service that sleeps.
Destinations chosen by producers and a dashboard are not planned.
