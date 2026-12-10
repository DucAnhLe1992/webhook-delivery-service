# Deployment

How to run the service on the internet for free: the API and a worker on
[Render](https://render.com), the database on [Neon](https://neon.tech), migrations run by GitHub
Actions, and a test receiver to deliver to. It also covers deploying changes, operating it, and
what to do when something goes wrong.

The free plans have limits that change how the service behaves, above all that it sleeps. Read
[What the free plans mean](#what-the-free-plans-mean) before relying on it.

## Contents

- [What runs where](#what-runs-where)
- [What the free plans mean](#what-the-free-plans-mean)
- [First deployment](#first-deployment)
- [How a change is deployed](#how-a-change-is-deployed)
- [Operating it](#operating-it)
- [Rolling back](#rolling-back)
- [When something goes wrong](#when-something-goes-wrong)
- [Connecting a producer](#connecting-a-producer)
- [Beyond the free plans](#beyond-the-free-plans)

## What runs where

```mermaid
flowchart LR
    P[Producer app] -->|"POST /deliveries"| WD
    subgraph WD["Render web service webhook-delivery"]
        S[webhook-api-and-worker] --> A[API on $PORT]
        S --> W[worker]
    end
    A -->|"direct connection"| DB[(Neon PostgreSQL)]
    W -->|"direct connection"| DB
    W -->|"signed POST /webhooks"| R["Render web service webhook-receiver"]
    GH[GitHub Actions] -->|"alembic upgrade head"| DB
    GH -.->|"all checks passed"| RD[Render deploys]
```

| Piece | Where | Defined in |
|---|---|---|
| API and one worker, in one container | Render, free web service `webhook-delivery`, Frankfurt | `render.yaml`, `Dockerfile` |
| Test receiver | Render, free web service `webhook-receiver`, Frankfurt | `render.yaml` |
| PostgreSQL | Neon, free plan, AWS Frankfurt (`eu-central-1`) | The Neon console |
| Migrations, before every deploy | GitHub Actions, job `migrate` | `.github/workflows/ci.yml` |
| Producers, API keys, replays, purges | `webhook-admin` on your machine, against Neon | |

Render's free plan has no background workers, so the container runs `webhook-api-and-worker`: it
starts the API and a worker as two processes, passes `SIGTERM` on to both, and stops both if
either stops, so that Render restarts the pair. Both are the same processes as when started
alone. The service and Neon are both in Frankfurt, because every claim and every result is a round
trip to the database.

## What the free plans mean

Checked against the providers' documentation in December 2026:

| Limit | Render free web service | Neon free plan |
|---|---|---|
| Sleeping | Spins down after 15 minutes without an incoming request, and takes about a minute to wake. | Suspends the database after 5 minutes without activity, and resumes in under a second. |
| Monthly allowance | 750 instance hours for the whole workspace, shared with your other free services. Past it, all of them are suspended until the next month. | 100 compute-hours per project, about 400 hours at the smallest size, and 5 GB of data sent. Using up either suspends the project until the next month. An idle project is never paused. |
| Size | 512 MB of memory. Measured: the service, API and worker, uses about 150 MB; the receiver about 50 MB. | 1 GB of storage per project, 20 GB per account; past it, writes fail. Measured: a delivered event takes about 0.8 KB with its attempt, so about a million fit. |
| Not included | Background workers, pre-deploy commands, cron jobs, shell access, private networking into the service, more than one instance, more than 30 seconds between `SIGTERM` and `SIGKILL`. Rollback to the two most recent deploys only. | Restoring to a moment more than 6 hours ago. |

What that means for deliveries:

- **The worker sleeps with the API.** Only an incoming request wakes the service: a producer
  submitting an event, someone reading a delivery, or the smoke test. A retry that falls due while
  the service sleeps waits until the next request wakes it, and is sent then. Attempts are counted
  only when made, so sleeping uses up no attempts; it only makes the waits longer. Keeping the
  service awake with a ping every few minutes would use about 720 of the workspace's 750 hours,
  and keep Neon awake too, past its 100 compute-hours, so it is not done.
- **A sleeping service holds the first request, about a minute.** Measured on a free Render
  service in December 2026: a `POST` from a program, not a browser, got its answer from the
  application 48 seconds later. A browser gets a loading page with `503` and `Retry-After: 5`
  instead. Producers must wait at least 90 seconds for an answer, or retry with the same
  `Idempotency-Key`.
- **A sleeping receiver costs a few attempts.** The worker waits 5 seconds for each network step,
  so its first attempts time out while the receiver wakes up, and are retried after about 10 and
  20 seconds. Render holds the requests rather than answering them, so a timed-out attempt may
  still reach the receiver once it is up: the receiver may get the webhook twice, with the same
  `webhook-id`, which is what the ID is for. Render's waking page is a `503`, never a `200`, so a
  webhook is never marked delivered without reaching the receiver.
- **The database wakes with the service.** The worker polls once a second, which keeps Neon awake
  while the service is. When Render spins the service down, Neon suspends 5 minutes later. The
  compute-hours used are roughly the hours the service is awake. The polling also counts towards
  the 5 GB of data Neon sends: measured locally, an idle worker reads about 2 MB an hour, so even
  a month without sleep would use about 1.4 GB, plus a little for TLS.
- **No metrics.** Nothing outside the container can reach a free service's other ports, so
  `API_METRICS_PORT` and `WORKER_METRICS_PORT` are `0`. Follow it with the logs, the API, SQL and
  `webhook-admin` instead; see [Operating it](#operating-it).
- **Render may restart a free service at any time.** The API and the worker stop cleanly on
  `SIGTERM`, and a delivery interrupted by a `SIGKILL` is sent again once its claim expires.

## First deployment

You need accounts on GitHub, Render and Neon, and this repository on GitHub with `render.yaml` on
`main`. Run the commands in this checkout, with `uv sync` done.

### 1. Create the database on Neon

1. In the Neon console, create a project. Name it as you like, keep the default **Postgres
   version 18**, which CI tests (a later major version needs a new project), and choose the
   region **AWS Europe Central 1 (Frankfurt)**.
2. Click **Connect** in the console's navigation. In the **Connect to your branch** dialog, keep
   the branch `main`, the database `neondb` and the role `neondb_owner`, and turn the
   **Connection pooling** switch off. Copy the connection string. It looks like
   `postgresql://neondb_owner:...@ep-cool-name-123456.eu-central-1.aws.neon.tech/neondb?sslmode=require&channel_binding=require`.

The host name must not contain `-pooler`. Neon's pooled endpoint is PgBouncer in transaction
mode, which refuses the time limits the service sets on every connection, and every process would
refuse to start with
`the database refused the time limits ... Use a direct (unpooled) connection.` See
[Limits set on every connection](../ARCHITECTURE.md#limits-set-on-every-connection).

The connection string holds the database password. Keep it out of files that Git tracks, and out
of `.env`, which holds your local settings: set it in your shell for the commands below. In
`.env`, it would become the database of every local command, so that `alembic upgrade head`,
run while writing a migration, would change production. Never paste it into a chat or an issue.

### 2. Prepare the database from your machine

```bash
# Asks for the connection string without showing it or saving it in your shell's history.
read -rsp 'Neon direct connection string: ' DATABASE_URL && echo && export DATABASE_URL

uv run alembic upgrade head                     # create the tables
uv run webhook-admin create-producer smoke      # for the smoke test; keep the key
uv run webhook-admin create-producer carrental  # for CarRental, later; keep the key
uv run webhook-admin new-webhook-secret         # the webhook secret; keep it for step 4
unset DATABASE_URL
```

The service accepts the URL as Neon gives it. Each API key is printed once: keep it, and the
secret, in a password manager. If a key is lost, create another with
`webhook-admin create-key <producer>`.

### 3. Let CI migrate the database

The `migrate` job in `.github/workflows/ci.yml` runs `alembic upgrade head` on the production
database, on every push to `main`, once every other check has passed. It reads the connection
string from a secret of the GitHub environment `production`:

1. In the repository on GitHub, open **Settings**, then **Environments**, then `production`. The
   first run of the `migrate` job created it; if it is missing, create it.
2. Under **Deployment branches and tags**, choose **Selected branches and tags** and add `main`.
   Only jobs running on `main` can then read the environment's secrets.
3. Under **Environment secrets**, add `DATABASE_URL` with the same direct connection string. Or,
   from this checkout, `gh secret set DATABASE_URL --env production`, which asks for the value
   without showing it.

Until the secret exists, the job migrates nothing and shows the warning **Production database
not migrated**. To approve each migration by hand, add yourself as a required reviewer of the
environment; deploys then wait for the approval too.

### 4. Create the services on Render

1. In the Render dashboard, choose **New**, then **Blueprint**, and click **Connect** next to this
   repository. If it is not listed, give Render's GitHub app access to it (**Configure account**,
   or on GitHub: **Settings**, **Applications**, Render, **Repository access**). Name the
   Blueprint, keep the branch `main`, and Render lists the two services from `render.yaml`.
2. Fill in the values the Blueprint asks for:

   | Service | Variable | Value |
   |---|---|---|
   | `webhook-delivery` | `DATABASE_URL` | The direct connection string. |
   | `webhook-delivery` | `WEBHOOK_SECRETS` | The `whsec_...` secret from step 2. |
   | `webhook-delivery` | `RECEIVER_URL` | `https://webhook-receiver.invalid/webhooks` for now, an address that reaches no one; step 5 sets the real one. |
   | `webhook-receiver` | `WEBHOOK_SECRETS` | The same `whsec_...` secret. |

   `RECEIVER_TOKEN` is generated by Render. The other settings are in `render.yaml`.
3. Click **Deploy Blueprint**. Render builds the image from the `Dockerfile` for each service and
   starts them right away. The first build takes a few minutes.

The `webhook-delivery` log then shows, as JSON lines, `started the API (pid …) and the worker
(pid …)`, the worker's `started ... retrying each delivery for about 24 h`, and Uvicorn's
`Application startup complete`.

### 5. Point the worker at the receiver

Render names each service's address after the service, and adds a suffix when the name is taken
on `onrender.com`, as in `webhook-receiver-x1y2.onrender.com`. A name as common as
`webhook-receiver` is likely taken, and `webhook-receiver.onrender.com` is then someone else's
service, which is why step 4 does not guess the address. Open `webhook-receiver`, copy its URL,
and set `RECEIVER_URL` on `webhook-delivery` to that URL followed by `/webhooks`. Render
redeploys the service with the new value. Until then, attempts fail with `connection_error` and
are retried; deliveries waiting for a retry go to the new address, because a worker reads
`RECEIVER_URL` when it sends.

### 6. Check it end to end

The smoke test submits one event and follows it until it is delivered, then asks the receiver
whether the webhook really arrived. Take `RECEIVER_TOKEN` from the receiver's **Environment** tab
on Render:

```bash
read -rsp 'API key of the smoke producer: ' API_KEY && echo && export API_KEY   # from step 2
read -rsp 'RECEIVER_TOKEN: ' RECEIVER_TOKEN && echo && export RECEIVER_TOKEN    # from Render
uv run python deploy/smoke_test.py \
  --api https://webhook-delivery-a1b2.onrender.com \
  --receiver https://webhook-receiver-x1y2.onrender.com
```

Use your services' addresses. CI runs the same script on every push, against the image started
with Compose, where everything is awake:

```text
23:26:02 Waiting until the API at http://127.0.0.1:8000 is ready.
23:26:02 Submitted delivery 885ff27c-90ae-421d-b8e3-1699e1c43318.
23:26:04 Delivered after 1 attempt(s), 2s after starting.
23:26:04 The receiver has it, received 1 time(s).
```

On Render, if the services were asleep, the first request takes up to a minute to answer, and
lines such as `Attempt 1 failed (timeout); the worker tries again later` come before
`Delivered`, while the receiver wakes up. `received 2 time(s)` then means that an attempt that
timed out still reached the receiver once it was up. Through a restart, or while Neon resumes
the database, the script asks again on `502`, `503` and `504` answers and on lost connections;
any other failure stops it at once. It exits with `0` when the webhook arrived, and with an
explanation otherwise. Run it after any change to the configuration.

## How a change is deployed

```mermaid
sequenceDiagram
    participant G as GitHub Actions
    participant N as Neon
    participant R as Render
    participant O as Old instance
    participant I as New instance
    Note over G: push to main
    G->>G: test, alert-rules, signature-interop, dependencies, image
    G->>N: migrate: alembic upgrade head
    G-->>R: every check passed (autoDeployTrigger: checksPass)
    R->>I: build the image, start it
    R->>I: GET /health until it answers
    R->>R: send traffic to the new instance
    R->>O: SIGTERM
    O->>O: the API finishes its requests, the worker its delivery
    Note over O: killed after 30 s if still running
```

- **Migrations run before the code that needs them.** The `migrate` job runs only after every
  other job passed, and Render deploys only once every check of the commit passed, the `migrate`
  job included. A failed migration fails the check, and the old code keeps running.
- **Old code keeps working with the new schema,** for the minutes between the migration and the
  deploy, and while both instances run. The schema check accepts a newer revision, and every
  migration must keep the previous version working: add first, remove later.
  `tests/unit/test_migrations.py` fails on a migration that does not, unless it says why it is
  safe. See [Deployment](../ARCHITECTURE.md#deployment).
- **Every check on the commit counts,** not only CI's: GitHub also attaches Dependabot's update
  jobs, and its check of `.github/dependabot.yml`, to commits on `main`. Render deploys a commit
  only if each of them passed, was skipped or was neutral; a failed or cancelled one holds the
  deploy until a later commit passes, or until you deploy by hand (**Manual Deploy**).
- **Commits that arrive together deploy once.** The `migrate` job runs one at a time, and GitHub
  cancels an older waiting one when a newer one queues. Render skips the commits whose job was
  cancelled, and deploys the newest, which contains them.
- **A change to `render.yaml` is applied when it is pushed,** by Render's Blueprint sync, and
  Render's documentation does not say that this waits for the checks. Keep `render.yaml` changes
  out of commits that add migrations. A commit whose message contains `[skip render]` is not
  deployed, which suits documentation changes.
- **For a while two workers run,** the old instance's and the new one's. They share the queue as
  any two workers do.
- **Render checks `/health`, not `/ready`.** Render stops routing to an instance whose health check
  fails for 15 seconds and restarts it after 60. A restart does not cure a database outage, so the
  liveness check is the right one. A worker that cannot start, for example because of a pooled
  `DATABASE_URL`, stops the whole container within a second, so the problem still shows: as a
  failed deploy, or as a service that keeps restarting with the reason in its log.
- **Both services deploy on every push to `main`.** They are built from the same image.
- **A change to an environment variable on Render** also restarts the service, without CI.

## Operating it

Run `webhook-admin` from your machine, with `DATABASE_URL` set to the direct connection string in
that shell only, as in step 2. It works on the database directly, which is the operator's
boundary; Render's free plan has no shell.

| Task | How |
|---|---|
| Read the logs | Render dashboard, service `webhook-delivery`, **Logs**. Every line is JSON (`LOG_FORMAT=json`), with fields such as `delivery_id`, `request_id`, `producer` and `event`; search for a delivery ID to see its every attempt. |
| Follow a delivery | `GET /deliveries/{id}` with the producer's API key: status and every attempt. |
| See the queue, or anything else | Neon's SQL editor, with the queries in [Checking health with SQL](USER_MANUAL.md#checking-health-with-sql). |
| Add a producer, add or revoke a key | `uv run webhook-admin create-producer`, `create-key`, `revoke-key`, `list`. |
| Replay failed deliveries | `uv run webhook-admin replay --failed-since <time>`; they are sent once the service is awake. |
| Purge old deliveries | `uv run webhook-admin purge`, now and then. A delivered event takes about 0.8 KB, so Neon's 1 GB holds about a million: at demo traffic, the purge keeps the history short rather than saving space. |
| Watch the free allowances | Render: **Billing**, monthly included usage. Neon: the project's **Usage** page. |
| Check that it works | `deploy/smoke_test.py`, as in [step 6](#6-check-it-end-to-end). |

**Rotating the webhook secret** follows the [usual steps](USER_MANUAL.md#rotating-the-webhook-secret)
on the services' **Environment** tabs: `WEBHOOK_SECRETS="<old> <new>"` on `webhook-delivery`, then
the new secret on `webhook-receiver`, then only the new one on `webhook-delivery`. Each change
restarts the service, and the worker finishes its delivery first.

**Rotating the database password** (Neon: **Roles**, reset password) breaks the connection string
everywhere at once: update `DATABASE_URL` on `webhook-delivery`, the `production` environment's
secret on GitHub, and wherever you keep it for `webhook-admin`.

## Rolling back

- **Code:** Render's **Rollback**, on the service's deploy history, returns to one of the two
  previous deploys on the free plan. Migrations are not undone, and need not be: the older code
  works with the newer schema, as during every deploy. Auto-deploy stays on, so the next push
  deploys again.
- **Data:** Neon restores a branch to any moment of the last 6 hours on the free plan, with its
  instant restore. Everything written since that moment is lost, deliveries included,
  so prefer replaying deliveries to restoring data when deliveries are the problem.

## When something goes wrong

| Symptom | Likely cause | What to do |
|---|---|---|
| `webhook-delivery` restarts again and again; its log says `The worker cannot start: the database refused the time limits ... Use a direct (unpooled) connection` | `DATABASE_URL` is Neon's pooled connection string. | Use the direct one, without `-pooler` in the host name. |
| The same, with `the database does not apply the time limits` | The database, or a pooler in front of it, drops the limits without a word. | As above. |
| The log says `The worker cannot start: the database has no tables yet` or `needs 0005 or later` | The migrations did not run on this database. | Check the `migrate` job on GitHub and its `DATABASE_URL` secret, or run `uv run alembic upgrade head` from your machine. |
| A push to `main` is not deployed | A check failed or was cancelled, CI's or one of Dependabot's; or the commit is still being checked. | Look at the commit's checks on GitHub, and re-run a failed one. A later commit whose checks pass deploys everything up to it. |
| The `migrate` job shows **Production database not migrated** | The `production` environment has no `DATABASE_URL` secret, or the job did not run on `main`. | Add the secret as in [step 3](#3-let-ci-migrate-the-database), and re-run the job. |
| Submissions answer `503` while reads still work, and Neon's usage page shows the project at 1 GB | The Free plan's storage is full, so writes fail. Nothing is lost: producers retry, and the worker tries again. | Run `uv run webhook-admin purge`, with a shorter `RETENTION_DAYS` if need be, though not below `IDEMPOTENCY_WINDOW_DAYS`. |
| The `migrate` job fails with `canceling statement due to lock timeout` three times | A long transaction holds a table the migration changes, perhaps an open SQL editor session. | End it, then re-run the job. |
| Deliveries fail with `connection_error`, `timeout` or HTTP `404` | `RECEIVER_URL` is wrong, or the receiver is down. | Fix it as in [step 5](#5-point-the-worker-at-the-receiver), then replay the failed deliveries. |
| Deliveries fail with HTTP `401` | The receiver's `WEBHOOK_SECRETS` differs from the service's. | Give both the same secret, then replay. |
| A producer's request takes about a minute, or times out | The service was asleep. | Normal on the free plan. The producer waits at least 90 seconds, or retries with the same `Idempotency-Key`. |
| Retries are hours late | The service slept through their due times. | Normal on the free plan: they are sent at the next request. |
| `POST` returns `503` with `Too many requests are in progress` | More than `MAX_CONCURRENT_REQUESTS` requests at once. | The producer retries. On a free instance, a burst may need spreading out. |
| Every free service of the workspace is suspended | The workspace used its 750 free instance hours. | They resume next month; or move a service to a paid plan. |
| `503` everywhere, and the log says the connection failed | Neon is unreachable, or the project used its compute-hours. | Check Neon's status and the project's usage. Producers' retries with their keys are safe. |
| `GET /received` on the receiver answers `401` | The request lacks the receiver's token. | Send `Authorization: Bearer <RECEIVER_TOKEN>`. |

## Connecting a producer

A producer, such as CarRental's backend, needs two settings, kept on its own host: the service's
address, such as `https://webhook-delivery.onrender.com`, and its API key, as a secret. The
receiver and the webhook secret are the service's business. Then, for each event:

1. `POST /deliveries` with `Authorization: Bearer <key>` and an `Idempotency-Key` that names the
   event, such as `booking-42-confirmed`.
2. Wait at least 90 seconds for the answer, because the service may be asleep.
3. On `202`, the event is stored. On `503` or another `5xx`, which Render's proxy may answer
   while the service restarts, a timeout or a lost connection, retry later with the same key. On
   `401`, `409`, `413` or `422`, fix the request; retrying will not help.

[Submitting events](USER_MANUAL.md#3-submitting-events) has the details, and
[the transactional outbox](USER_MANUAL.md#recommended-integration-the-transactional-outbox) shows
how to never lose an event between the producer's database and this service.

CarRental's backend does all of this with its outbox relay. On its own Render service, set
`WEBHOOK_SERVICE_URL` to this service's address and `WEBHOOK_SERVICE_API_KEY` to the `carrental`
producer's key, after running its migration 0008; its
[README](https://github.com/DucAnhLe1992/CarRental#booking-events) has the details. Then book a
car with Stripe's test card, and `GET /received` on the receiver shows `booking.created` and
`booking.confirmed`.

## Beyond the free plans

To keep the service awake and the worker sending at all times, as of December 2026:

| Change | Cost a month |
|---|---|
| `webhook-delivery` on Render's Starter plan, running `webhook-api` | about 7 dollars |
| A Render background worker on the Starter plan, running `webhook-worker` | about 7 dollars |
| Neon's Launch plan, the database always on at its smallest size | about 19 dollars |

With paid services, three things change. Migrations can move from CI to Render's pre-deploy
command (`alembic upgrade head`). The worker gets its own service, so the API and the worker
restart and scale apart, and `webhook-api-and-worker` is no longer needed. And Prometheus can
scrape the metrics ports over Render's private network, with the
[alert rules](../deploy/prometheus/alerts.yml) as they are.
