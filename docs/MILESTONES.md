# How it was built

The service was built in four milestones, tightened in a pass called 4.1 after a review by an AI
assistant, Perplexity, then prepared to run for real in milestone 5: opened to several producers
safely in 5.1, given a limit on every wait in 5.2, made observable and repairable in 5.3, fixed
after a second AI review in 5.3.1, deployed on free plans in 5.4, checked again after a third
review in 5.4.1, and after a fourth, and the first real deployment, in 5.4.2. Milestone 6 then
connected its first producer, CarRental. The reviews were written by the AI assistant, not by
people; each finding was checked against the code first.
Each milestone added a single guarantee, then ended with three experiments that broke the system on
purpose. Each experiment's result explains why the next milestone was needed. This document records
the steps, the questions and the answers.

For how the finished service works, see the [user manual](USER_MANUAL.md) and
[ARCHITECTURE.md](../ARCHITECTURE.md).

| Milestone | Git tag | What it added | Guarantee gained | What its experiments exposed |
|---|---|---|---|---|
| [1. Send it now](#milestone-1-send-it-now) | `milestone-1` | An endpoint that sends each webhook during the request | None yet: an event arrives only if the receiver is up at that moment | Events are lost, and a timeout means "unknown" |
| [2. Store before acknowledging](#milestone-2-store-before-acknowledging) | `milestone-2` | PostgreSQL, `202` after commit, `503` when storage is down | An accepted event is never lost | Nothing sends the stored events |
| [3. A separate worker](#milestone-3-a-separate-worker) | `milestone-3` | A worker process that claims, sends, records and retries | Stored events are sent and retried, even while the API is down | A crashed worker strands its delivery, retries never stop, and duplicates are possible |
| [4. Reliability](#milestone-4-reliability) | `milestone-4` | Expiring claims, claim tokens, attempt history, backoff and limits, `Idempotency-Key`, `SKIP LOCKED` | At-least-once delivery through crashes, bounded retries, safe producer retries, many workers | Nothing new. An AI review then found guarantees stated more strongly than the code kept them |
| [4.1. Tighter guarantees](#milestone-41-tighter-guarantees) | `milestone-4.1` | A sender that reads only the status code, a worker loop no error can stop, honest `503` answers, a hard retry cap, a guarded test database, 14 more tests, the demo | Every guarantee worded exactly as the code keeps it, and no receiver answer can stop a worker | The remaining work is operations (milestone 5) |
| [5.1. Trust](#milestone-51-trust) | `milestone-5.1` | Producers with hashed API keys, deliveries and idempotency keys scoped per producer, a body-size limit, signed webhooks with secret rotation, settings that never print secrets, 27 more tests | Only registered producers get in, each sees only its own deliveries, and a receiver can tell a genuine webhook from a forged, changed or replayed one | A signature covers only what it signs, so the ID, the timestamp and the producer's name must be inside it |
| [5.2. Bounded waits](#milestone-52-bounded-waits) | `milestone-5.2` | Limits on every database wait, migrations that give up on a lock, sessions that close before the response, TCP keepalives, `/ready` next to `/health`, a worker that waits for the database and checks its schema, 18 more tests | A stuck lock, a slow statement or a dead network gives a quick error that is retried, never a hang, and an outage makes the API unready rather than dead | A database that freezes while its network keeps answering still holds up queries already sent to it |
| [5.3. Observability and operations](#milestone-53-observability-and-operations) | `milestone-5.3` | JSON logs with request and delivery IDs, Prometheus metrics on ports of their own with the queue read from the database, alert rules, `webhook-admin replay` and `purge`, 33 more tests | Operators see whether anything is late and why, can follow any event, and repair failures without hand-written SQL | Every layer that drops duplicates must remember longer than the layer before it may resend |
| [5.3.1. Review fixes](#milestone-531-review-fixes) | `milestone-5.3.1` | About a day of retries by default, replays at a rate, an idempotency window that retention may not undercut, scripts that rerun the mutation, signature, alert-rule and dead-connection checks, 17 more tests | A receiver can be down for hours without a delivery failing, a replay cannot flood a receiver that has just recovered, and a reader can rerun every check the documents describe | A test that could never fail, and a pooler that would silently drop the database limits |
| [5.4. Deployment](#milestone-54-deployment) | `milestone-5.4` | A Docker image, the API and a worker in one container, a Render Blueprint, migrations run by CI before each deploy, a check that every connection has the database limits, a limit on requests in progress, a public-safe test receiver, Compose profiles, a smoke test, typed and audited code, 22 more tests | The service runs on the internet for free with every earlier guarantee intact, and a configuration that would weaken one, such as a pooled connection string, stops it with the fix in the message | Free hosting sleeps, so a retry waits for the next request; and stale bytecode can outlive a mutation |
| [5.4.1. Review fixes](#milestone-541-review-fixes) | `milestone-5.4.1` | A test that reads every migration for operations that break the previous release, tests on Python 3.12 and 3.13, a warning when production was not migrated, Dependabot's first updates, documents rechecked against the providers and measured, 25 more tests | A migration that would break the release still running fails CI unless it says why it is safe, and the documents promise only what the free deployment delivers | A retry window counted in attempts survives a sleeping worker, where a deadline would fail deliveries nobody tried |
| [5.4.2. Last review fixes](#milestone-542-last-review-fixes) | `milestone-5.4.2` | A migration test that finds migrations as Alembic does and reads the functions `upgrade()` calls, a smoke test that asks again through restarts, settings that never print the database password, the reviews named as AI reviews, 8 more tests | Every migration is checked whatever its file is called, and the one end-to-end check of the deployment rides out a restart | A lint sees shapes, not meaning: a new default passed it and failed 28 of the previous release's tests |
| [6. CarRental, the first producer](#milestone-6-carrental-the-first-producer) | `milestone-6` | In CarRental: an outbox table written in each booking transaction, a relay that sends its events with their id as the `Idempotency-Key`, a startup check for the migration, 30 more tests | Every booking change becomes a webhook, at least once, and no booking waits for the delivery service | One booking's events can arrive out of order, so they carry a sequence |

## Milestone 1: send it now

**Goal.** Get the HTTP path working end to end: accept an event, send it as a webhook in the
[Standard Webhooks](https://www.standardwebhooks.com) format, and classify the result.

**What was built.**

- `POST /deliveries` validated the event, gave it a new random ID, and sent it to the receiver
  while the producer waited. It answered `200` if the receiver accepted it, `502` if the receiver
  failed or could not be reached, and `504` on a timeout.
- `sender.py`: one attempt, classified as delivered, retryable failure or permanent failure. It is
  still used today.
- `dev/receiver.py`, a test receiver with `ok`, `slow`, `error` and `reject` modes.
- Tests with a mock HTTP transport, Ruff and CI. HTTPX2, Pydantic's maintained continuation of
  HTTPX, replaced HTTPX because Starlette's test client prefers it.

**Experiments.**

1. **Receiver stopped.** Stop the receiver and send an event: `502` with `connection_error`.
   *Where is the event now?*

   Nowhere. It existed only in the API's memory during the request, and the API kept no copy.
   Only the producer can save it now, by storing and resending it itself, so the service adds
   nothing yet.

2. **Receiver slow.** Switch the receiver to `slow` and send: `504` after 5 seconds, yet the
   receiver processed the event. *If the producer sends it again, can the receiver tell it is a
   duplicate?*

   No. A timeout means "unknown", not "failed": the request arrived and was processed, and only
   the answer was missing. The resend gets a new random ID, so the receiver sees two different
   events and might, for example, confirm a booking twice. A retry is safe only if every copy
   carries the same ID.

3. **Receiver failing.** Compare `/mode/error` (500) with `/mode/reject` (400). *Why is one
   worth retrying and the other not?*

   A `500` means the receiver has a problem right now, such as a crash, a deploy or a database
   blip, and the same request may succeed later. A `400` means the request itself is wrong.
   Sending it again gets the same answer, so retrying only wastes work and hides the bug.
   Timeouts, connection errors, `408` and `429` are temporary too.

**Lesson.** Sending during the request ties accepting an event to the receiver being up. An event
needs a home that outlives the request, and an ID that outlives an attempt.

## Milestone 2: store before acknowledging

**Goal.** Never lose an accepted event.

**What was built.**

- PostgreSQL 18 in Docker Compose, SQLAlchemy models, and the Alembic migration `0001` for the
  `deliveries` table.
- `POST /deliveries` stores a `pending` row, commits, and only then answers `202 Accepted` with a
  `Location` header. It no longer sends anything.
- `GET /deliveries/{id}`.
- `503` with `Retry-After: 5` when the database is unreachable. Pooled connections are tested
  before use, so the API recovers from a database restart without being restarted.
- Integration tests against a real, migrated `webhooks_test` database, and CI with a PostgreSQL
  service, `alembic upgrade head` and `alembic check`.

**Experiments.**

1. **Restart the API.** Submit an event, restart the API, and `GET` the delivery: it is still
   there. *What does `202` promise that milestone 1's `200` could not?*

   `202` means "stored: the service is now responsible for this event". It survives restarts
   because it is committed. Milestone 1's `200` meant "delivered just now", and every other answer
   meant "this is still your problem". The promise moved from the receiver's state, which the
   service does not control, to the service's own storage, which it does.

2. **Stop the database.** Submit: `503`. *Why must the API never answer `202` here, and what
   should the producer do?*

   `202` would be a lie: the producer would drop its copy, and the event would exist nowhere.
   With `503`, the producer keeps the event and tries again after `Retry-After`. When the database
   returns, the API recovers by itself.

3. **Look inside.** Every row stays `pending`. *Who is going to send them?*

   Nobody yet. The API's job ends at the commit. Sending needs its own process, which is
   milestone 3.

**Lesson.** An acknowledgement is a promise. Make it only once the event is durable, and say "not
accepted" plainly when it is not.

## Milestone 3: a separate worker

**Goal.** Send stored deliveries, and retry failures, independently of the API.

**What was built.**

- `uv run webhook-worker`: a loop that claims the oldest due `pending` delivery, sends it with no
  transaction open, records the result, and sleeps `POLL_INTERVAL_SECONDS` when nothing is due.
- The claim was one atomic statement,
  `UPDATE … WHERE id = (the oldest due row) AND status = 'pending' RETURNING *`. Because
  PostgreSQL checks the status again after waiting for a row lock, two workers could not claim
  the same row.
- A fixed retry delay (`RETRY_DELAY_SECONDS`, 10 seconds), with no limit on attempts.
- Migration `0002`: columns for the last result, and a partial index for due `pending` rows.
- A clean stop on Ctrl+C and `SIGTERM`, and polling through database outages.
- A race test that holds a real row lock and waits until `pg_stat_activity` shows the second claim
  blocked, so it does not depend on timing.

**Experiments.**

1. **Stop the API.** With the receiver answering `500`, submit two events and stop the API. Then
   switch the receiver to `ok`: both are delivered while the API is down. *Why can the two
   processes run independently?*

   They never talk to each other. The API writes rows, the worker reads and updates them, and the
   database is the contract between them. Each can be stopped, restarted, deployed or scaled on
   its own. Their only shared dependency is PostgreSQL.

2. **Slow receiver.** The worker times out after 5 seconds and tries again 10 seconds later, and
   the receiver logs the same ID as `DUPLICATE`. *Why does a stable ID matter here, and why must
   the receiver still check it?*

   The delivery ID is created once, when the event is stored, and sent as `webhook-id` with every
   attempt. In milestone 1, a resend got a new ID. A stable ID makes duplicates recognizable, but
   the service cannot prevent them: after a timeout it cannot know whether the receiver processed
   the event, and not resending would risk losing it. So delivery is *at least once*, and
   dropping duplicates is the receiver's job.

3. **Kill the worker mid-send.** With `kill -9`, the delivery stays `processing`, even after the
   worker restarts. With Ctrl+C, it is finished and recorded. *Why do the two endings differ, and
   what would recover the stuck delivery?*

   Ctrl+C runs the worker's signal handler, which lets it finish the current delivery and save
   the result. `kill -9` cannot be caught: the process dies between claim and record, and the row
   says `processing` forever, because workers only claim `pending` rows. A restarted worker does
   not know what the dead one held. The fix is a claim that expires, called a lease, plus a token
   so that the old worker, if it was only frozen, cannot overwrite the new worker's result. That
   is milestone 4.

**Lesson.** Separating accepting from delivering separates their failures. But any claim a process
holds must survive that process dying.

## Milestone 4: reliability

**Goal.** Stay correct when any process dies at any moment, when producers repeat requests, and
when several workers run at once.

**What was built.**

- The `delivery_attempts` table, with one row per attempt, opened when the delivery is claimed.
- Claims that expire. `next_attempt_at` doubles as the claim's expiry, `CLAIM_TIMEOUT_SECONDS`
  after the claim, and the claim token is the attempt's ID. Saving a result is fenced by
  `WHERE claim_token = :mine`.
- `FOR UPDATE SKIP LOCKED` replaced the repeated status check, so workers skip rows that others
  are claiming instead of waiting for them.
- Attempts counted at claim time, `MAX_ATTEMPTS`, and exponential backoff with ±20% jitter,
  capped at `RETRY_MAX_DELAY_SECONDS`.
- `Idempotency-Key`, stored with `INSERT … ON CONFLICT DO NOTHING`, plus a SHA-256 fingerprint of
  the request. A replay is marked `Idempotent-Replayed: true`, and a reused key with different
  content gets `409`.
- Migration `0003`. It includes a data step that puts deliveries stranded in `processing` by
  milestone 3's never-expiring claims back in the queue.
- 39 tests, including deterministic race tests. Seven safeguards were removed one at a time to
  confirm that a test fails each time.

**Experiments.**

1. **Crash a worker, again.** Start a worker with `CLAIM_TIMEOUT_SECONDS=15`, set the receiver to
   `slow`, submit, and `kill -9` the worker while it waits. About 15 seconds after the first claim,
   another worker sends the delivery again. Attempt 1 is `claim_expired`, attempt 2 is
   `delivered`, and the receiver logged the ID twice. *Why can't the service avoid that
   duplicate? If the first worker had only been frozen, what stops it from overwriting the result
   when it wakes up?*

   The receiver processed the event, but the worker died before it could record that. To the
   database, a worker that died before sending, one that died after sending, and one that is only
   slow all look the same: a claim with no result. The only safe choice is to send again, so the
   duplicate is the price of never losing an event. A frozen worker is stopped by its claim token.
   The takeover replaced the token, so the late write, `WHERE claim_token = :old`, matches no row
   and changes nothing. This is a *fencing token*.

   In the live run, attempt 1 started at 23:06:36.918 UTC and was closed as `claim_expired`
   15.9 seconds later, and attempt 2 was delivered in 2 ms.

2. **Watch it give up.** With the receiver answering `500` and `MAX_ATTEMPTS=4`, the worker
   retried after 12.1, 17.2 and 48.4 seconds, then marked the delivery `failed`. These are the
   nominal waits of 10, 20 and 40 seconds, with jitter and up to a second for the next poll. *Why
   should the wait grow, why add randomness, and why stop at all?*

   Growing waits retry short blips quickly, but give a struggling receiver room to recover instead
   of hammering it. Randomness spreads out deliveries that failed together, so they do not all
   return in the same second when the receiver comes back. Stopping turns a hopeless delivery into
   a visible `failed` one, frees the workers for other deliveries, and gives receivers a bounded
   window, about 21 minutes with the defaults, for remembering IDs. Because attempts are counted
   at claim time, even a delivery that crashes every worker stops.

3. **Send the same event twice.** The same key returns the same `delivery_id`, marked
   `Idempotent-Replayed: true`. Different content with that key gets `409`. *The API already
   answers `202`, so why does the producer need a key at all? What if the `202` gets lost?*

   If the connection drops after the commit but before the `202` arrives, the producer cannot tell
   "stored" from "never arrived", and has to send again. Without a key, the resend becomes a
   second delivery with a new `webhook-id`, which the receiver cannot recognize as a duplicate.
   With a key, the resend finds the original. The fingerprint turns a key reused for different
   content into a loud `409`, instead of silently returning the wrong delivery.

**Lesson.** Any process can die between any two steps. So every step must be safe to repeat, and
every write must prove that its writer still owns the work.

## Milestone 4.1: tighter guarantees

**Goal.** Make every guarantee exactly as strong as the code, no stronger, and test the edges where
an outcome becomes uncertain. No new features.

**Why.** After milestone 4, a review by an AI assistant, Perplexity, read the code against the
documentation. Each finding below was checked against the code, and the behavioral ones were
reproduced with a local test server. The two marked "found while checking" were not in the review.

| Finding | Evidence |
|---|---|
| A `503` said "the delivery was not accepted", but the connection can fail after PostgreSQL has committed. | Now a test: a session that commits, then raises a connection error. |
| `DELIVERY_TIMEOUT_SECONDS` limits each network step, not the attempt, so "3 × the timeout" does not bound an attempt. | A body sent at 1 byte per second kept an attempt with a 2-second timeout busy for 7 seconds. |
| The worker read every response body in full. | A 256 MB body added 513 MB to the worker's memory. |
| A body that does not decode stopped the worker (found while checking). | A `200` with a corrupt gzip body raised `DecodingError` out of the worker loop. |
| A full connection pool answered `500`, not `503` (found while checking). | SQLAlchemy's pool `TimeoutError` is not an `OperationalError`. |
| The retry "maximum" could be exceeded by 20%. | A capped wait with maximum jitter came to 4,320 seconds against a 3,600-second maximum. |
| The tests would empty any database `TEST_DATABASE_URL` named. | The fixture checked nothing before `TRUNCATE`. |
| Some sentences in the docs claimed more than the code does. | Claim expiry versus takeover, what an attempt row proves, and which invariants the database enforces. |

**What changed.**

- The sender streams the response, decides by the status code, and closes the connection without
  reading the body. Every request error, not only transport errors, becomes a retryable result.
- The worker loop logs an unexpected error with its traceback and carries on. The delivery it held
  is sent again once its claim expires, and the attempt still counts.
- A `503` for a submission now says the outcome is unknown and to retry with the same
  `Idempotency-Key`. Reads get their own message, and a full connection pool gives `503` too.
- Waits are capped again after the jitter, so `RETRY_MAX_DELAY_SECONDS` is a hard limit.
- The test fixtures refuse a database whose name does not end in `_test`, or the one
  `DATABASE_URL` names, and quote the name when they create a database.
- Delivery states and attempt outcomes moved to `domain.py`, so the database models no longer
  import the HTTP sender.
- 14 more tests, 53 in all:
  - the sender against a real HTTP server (a slow body, a huge body, a corrupt body, a dropped
    connection, no answer);
  - a commit whose answer is lost, and a full connection pool;
  - a late result racing a takeover that holds the row lock;
  - the same key with different content at the same moment, and after the first request rolls
    back;
  - a database failure while a result is saved, and an unexpected error in the worker loop.

  The multi-worker test now runs its threads as futures, so an error or a hang in any thread
  fails it.
- `dev/demo.py` plays four scenes with real processes, including a worker killed with `SIGKILL`.
- The docs state each guarantee exactly.

**Decided against.**

- **Saving the receiver URL on each delivery.** A planned move of the receiver would strand
  waiting deliveries at the old address. Waiting deliveries follow the current `RECEIVER_URL`, and
  every worker needs the same value. With several receivers, a delivery would point to a
  destination by ID, whose URL could change.
- **Renaming "at least once".** The term stays, qualified: within the retry window.
- **Changing the timestamps from `now()`.** It is the transaction's start time, which differs from
  the wall clock only by the length of these transactions: milliseconds.
- **Killing a real worker in CI.** It depends on timing, so it lives in the demo.
- **A constraint for every invariant.** Some, such as ordering of timestamps, would turn a clock
  adjustment into a failure. The docs now list exactly which invariants the database enforces.
- **A deadline for a whole attempt, for now.** It needs `async` cancellation or a custom transport.
  Streaming removed the slow-body case. A receiver that sends its status line a few bytes at a time
  can still outlast a claim, which costs a duplicate, never a corrupted state.

**Experiments.**

1. **Run the demo.** Run `uv run python dev/demo.py`. Scenes 3 and 4 both end with the receiver
   processing the same event twice. *The two duplicates have different causes. What are they, and
   why can the service prevent neither?*

   In scene 3, the receiver processed the event but answered after the worker had stopped
   waiting. In scene 4, the worker died after sending and before saving a result. In both cases,
   the service is left without an answer. "Processed but unconfirmed" and "never arrived" look
   identical from its side, and only the receiver knows which happened. Sending again is the only
   choice that never loses an event. So the service makes the duplicate recognizable, with the
   same `webhook-id`, and the receiver drops it.

2. **Break the record step.** Remove `.with_for_update()` from the `SELECT` in `record_attempt`
   and run `uv run pytest -k "late_result or taken_over"`. The new test fails, while the older
   takeover test still passes. *The token is checked in the `WHERE` clause anyway. Why does the
   check need a row lock?*

   Without the lock, the late worker's `SELECT` reads the last committed version of the row. The
   takeover has not committed yet, so that version still has the late worker's token, and the
   check passes. The late worker's updates then wait behind the takeover's locks and apply after
   it commits. They overwrite attempt 1's `claim_expired` and mark the delivery `delivered`, while
   worker B is still sending attempt 2. With `FOR UPDATE`, the `SELECT` waits for the takeover, and
   PostgreSQL evaluates the `WHERE` clause again on the new version of the row. The new token does
   not match, so nothing is returned. The check and the write become one step that a takeover
   cannot slip between. The older test lets the takeover finish first, so the old token is gone
   either way; only real contention shows the difference.

3. **Lose a commit.** Read
   `test_a_submission_whose_commit_was_not_confirmed_can_be_retried_with_its_key`. PostgreSQL
   commits, then the connection fails, and the API answers `503`. *Why can't the API answer
   correctly, and why does an `Idempotency-Key` make it harmless?*

   The answer to `COMMIT` travels over the same connection that failed. "The commit never arrived"
   and "the commit happened, but its answer was lost" look the same to the API: the same
   uncertainty as a receiver's timeout, one boundary further in. Finding out would mean asking a
   database that is not answering. So the API says the outcome is unknown and tells the producer
   how to settle it. A retry with the same key either stores the delivery or runs into the stored
   one and replays it, so exactly one delivery exists either way. Without a key, the retry could
   store a second one.

**Lesson.** A guarantee is only as strong as its weakest sentence. Every boundary where an answer
can be lost, whether at the receiver, the database or a worker, has the same shape: "not done" and
"done but unconfirmed" look alike. The answer is always a stable identifier that makes the retry
safe, and a test that puts the system exactly on that boundary.

## Milestone 5.1: trust

**Goal.** Know who is calling, keep producers apart, and let the receiver prove that each webhook
came from the service, unchanged and recently. Milestone 5 was split into four parts, and this one
came first: CarRental and Friendster, the first two producers, should not share an open endpoint.

**Why.** Until now, anyone who could reach the API could submit events and read any delivery by
its ID. Every caller shared one set of idempotency keys. A request body of any size was read into
memory. And a receiver could not tell a webhook from the service from a request anyone could
send. That was acceptable on one machine, not with two apps and a receiver on a network.

**What was built.**

- `producers` and `api_keys` tables, in migration `0004`. Every delivery now has a producer, and
  deliveries stored earlier get one named `legacy`. Idempotency keys are unique per producer.
- API keys: `wds_` and 32 random bytes, shown once, stored as a SHA-256 hash with the first 12
  characters for display. A FastAPI dependency turns `Authorization: Bearer <key>` into a
  producer, or answers `401`. A producer can have several keys, and a revoked key is refused from
  the next request.
- Every read and every idempotency check is scoped to the producer. Another producer's delivery
  is `404`.
- `webhook-admin`, a command to create producers and keys, list them, revoke keys, and make
  webhook secrets.
- `MAX_EVENT_BYTES`, 64 KiB by default, enforced while the body arrives: by `Content-Length`
  before anything is read, and by counting the bytes of a body sent in chunks.
- `signing.py`, with Standard Webhooks `v1` signatures. The sender signs every attempt with every
  secret in `WEBHOOK_SECRETS`, and the worker does not start without one. The webhook body names
  its producer.
- The test receiver checks signatures, and keeps the latest copy of each webhook exactly as it
  arrived, for replay experiments. The demo gained a fifth scene, with two producers and an
  attacker.
- 27 more tests, 80 in all. Sixteen hand mutations, one per safeguard, each made a test fail.

**Found while building.**

| Finding | What changed |
|---|---|
| Pydantic repeats a rejected setting in its error message, so a malformed `WEBHOOK_SECRETS`, or a `DATABASE_URL` with its password, would be printed at startup, into the logs. | Settings errors name the setting and the problem, never the value. Pydantic shortens long values in the middle, so the test looks for fragments of the secrets, not whole ones. |
| The body limit reads the settings on every request, so an invalid setting let the API start, then answer `500` to every request, even `/health`. | The API reads its settings at startup and refuses to start. |
| With one receiver for several producers, the receiver could not tell who sent an event, because producers choose event types freely. | The producer's name is in the signed body. A header would not be covered by the signature. |
| With idempotency keys shared by all producers, a second producer using the same key and content would be told its event was stored, and get the other producer's delivery back. | Keys are unique per producer. |
| The demo read friendster's delivery with carrental's key, and got `404`. | The demo reads each delivery as its owner. The scoping worked on its first real test. |

**Decided against.**

- **JWTs or OAuth 2 client credentials.** They suit many clients and a separate identity
  provider. For a few server-side producers, an opaque key that can be revoked at once is simpler;
  a JWT stays valid until it expires, unless a deny list is added.
- **A slow hash for API keys.** See experiment 3.
- **An administration endpoint.** It would need an administrator credential of its own.
  `webhook-admin` relies on database access, which operators have anyway.
- **Webhook secrets in the database.** The worker needs the secret itself to sign, so it could
  not be stored as a hash, and every database copy would contain it.
- **A webhook secret per producer.** The signature proves that the service sent the webhook. Which
  producer submitted the event is the `producer` field, inside the signed body.
- **Public-key signatures (`v1a`).** Worth it for third-party receivers, which should not hold a
  secret that can sign. Not for one receiver run by the same team.
- **Retrying when the receiver answers `401`.** It is a 4xx like the others: sending the same
  webhook again cannot fix secrets that differ. The rotation procedure avoids it, and failed
  deliveries can be replayed once the secrets are fixed.
- **Recording when each key was last used, for now.** It would make every authenticated request
  a write, or need batching. It is listed as a known gap, with rate limits and key expiry.

**Experiments.**

1. **Forge and replay a webhook.** Run `uv run python dev/demo.py` and read scene 5. Or, with the
   test receiver and a worker running, submit an event, read its captured copy with
   `curl localhost:9000/received`, and post it back to `localhost:9000/webhooks` with `curl`:
   unchanged, with another `booking_id` in the body, and with a new `webhook-timestamp`. *A
   signature proves who sent a webhook and that its body is unchanged. Why does it also cover the
   timestamp and the `webhook-id`?*

   A receiver relies on three things: what happened (the body), when the webhook was sent (the
   timestamp), and which event it is (the ID). Whoever captures a webhook can change any part the
   signature does not cover. If the timestamp were not signed, a webhook captured a month ago
   could be sent with today's timestamp and pass the age check. If the ID were not signed, the
   copy could get a new ID and pass the duplicate check. With both signed, the only replay left is
   an exact copy within five minutes, and an exact copy carries an ID the receiver has already
   processed. That is what scene 5 shows: the unchanged copy gets `200` but is logged as a
   duplicate, and the changed ones get `401`. Two things a signature does not do: it does not hide
   the content, which is HTTPS's job, and it does not prove the event is true. It proves that the
   service sent it, and the `producer` field says which authenticated producer submitted it.

2. **Two producers, one key.** Run `uv run webhook-admin create-producer friendster`, submit an
   event with an `Idempotency-Key` that carrental already used, then ask for one of carrental's
   deliveries with friendster's key. *Why are idempotency keys scoped to a producer, and why is
   the answer `404` rather than `403`?*

   An idempotency key is a name a producer gives its own request. Two apps that both choose
   `order-1` are a coincidence, not a repeat. With one shared set of keys, the second app would be
   told its event was stored while getting the other app's delivery back, so its own event would
   silently vanish. With different content it would get `409`, and a legitimate event would be
   refused. A producer could also find out which keys others had used. Scoping makes the producer
   part of what identifies a request. As for `404`: a `403` says "this exists, but not for you",
   which confirms the ID. A `404` is the same answer as for an ID that never existed, so it tells
   the caller nothing. Delivery IDs are random UUIDs, so guessing one is hopeless anyway; the
   uniform answer means that even a leaked ID tells another producer nothing. GitHub answers
   `404` for private repositories for the same reason.

3. **Look inside `api_keys`, then replace a key.** Run
   `docker compose exec db psql -U webhooks -c "SELECT prefix, key_hash, revoked_at FROM api_keys"`,
   then `uv run webhook-admin create-key carrental`, switch to the new key, and revoke the old one
   with `uv run webhook-admin revoke-key <prefix>`. *Why can a lost key not be recovered, and why
   is SHA-256 enough here when passwords need a slow hash such as bcrypt or Argon2?*

   Only the hash is stored, and a hash cannot be reversed. Nobody can read a key back: not the
   operator, and not an attacker with a copy of the database, which is the point, because a copy
   of the database then grants no access. A lost key is replaced, and several keys per producer
   make that painless. Passwords need slow hashes because people choose them, from a space small
   enough to search: with a leaked hash, an attacker tries billions of likely passwords per second,
   and a slow hash cuts that to thousands. A key is 32 random bytes, 2^256 possibilities. At a
   trillion guesses per second, finding one would take about 10^57 years, so making each guess
   100,000 times slower changes nothing. It would cost every request tens of milliseconds of CPU,
   though, which makes the API easier to overload. And slow hashes are salted, so the API could no
   longer find a key by looking up its hash in an index. The randomness of the key does the job a
   slow hash does for a password.

**Lesson.** Trust does not travel on its own. Each boundary needs its own proof: an API key from
producer to service, a signature from service to receiver. And a proof covers only what it signs.
Whatever it leaves out, an attacker can change, which is why the signature covers the ID and the
timestamp, not only the body, and why the producer's name goes inside the body, not in a header.

## Milestone 5.2: bounded waits

**Goal.** Give every wait a limit, so that a slow, stuck or vanished database becomes quick errors
that are retried, instead of requests and workers that hang. And tell a process that is dead from
one that cannot serve right now.

**Why.** Each of these was measured before the change:

- A request whose `Idempotency-Key` was held by a transaction that had not ended waited exactly as
  long as that transaction: 10 seconds in the probe, and without any limit.
- A request waited up to 30 seconds, SQLAlchemy's default, for a pooled connection.
- While migration `0004` waited for one open reader, an ordinary `SELECT` on `deliveries` waited
  behind the migration for as long as the reader stayed open.
- A request kept its session, with its pooled connection and its transaction, until its response
  had been sent.
- A connection whose network was cut, with libpq's defaults, was still waiting for an answer 90
  seconds later. Keepalive probes would only have started after two hours.
- `/health` said nothing about the database, and since 4.1 a worker started against a database
  without the tables logged the same error every second.

**What was built.**

- Five settings: `DATABASE_CONNECT_TIMEOUT_SECONDS`, `DATABASE_POOL_TIMEOUT_SECONDS`,
  `DATABASE_STATEMENT_TIMEOUT_SECONDS`, `DATABASE_LOCK_TIMEOUT_SECONDS` and
  `DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_SECONDS`. One engine factory, `db.create_db_engine`,
  applies them to every connection, as PostgreSQL startup options, and the API, the worker,
  `webhook-admin` and the tests all use it. The lock timeout must be shorter than the statement
  timeout.
- TCP keepalives and `TCP_USER_TIMEOUT` on every connection, so a dead one fails in about 25
  seconds.
- Migrations give up after `DATABASE_LOCK_TIMEOUT_SECONDS` waiting for a lock, and have no
  statement timeout.
- The request's session closes when the route function returns, before the response is sent.
- `GET /ready` next to `GET /health`. `schema.py` names the newest migration the code needs, and
  readiness requires that revision or a later one. A test checks that migrations are numbered in
  order and that the code requires the newest.
- At startup the worker waits for the database, then exits if the schema is behind. Its log names
  the reason for each database error, and a session that PostgreSQL ended counts as a database
  error, not a bug.
- The `503` answers say the storage is "unavailable or too busy".
- A sixth demo scene: a frozen transaction, an API that cannot reach its database, and a worker
  against a database without tables.
- 18 more tests, 98 in all. Sixteen more hand mutations, one per safeguard, each made a test fail.

**Found while building.**

| Finding | What changed |
|---|---|
| FastAPI 0.165 ends a dependency with `yield` after the response is sent. The session, its pooled connection and its open transaction stayed with the request while the response traveled to the client. | `SessionDep` uses `scope="function"`. A test checks that no pooled connection is in use when the response starts. |
| PostgreSQL ending an idle transaction surfaces as `InternalError`, not `OperationalError`, so the worker would have logged it as a bug, with a traceback. | `db.storage_unavailable` also counts a connection that the database ended. A test makes sure that a broken constraint still counts as a bug. |
| A migration waiting for a lock queues every later query on its table. Lock timeouts for requests alone would still let a migration stall the service. | Migrations get the lock timeout too. Measured on a copy at `0003`: the migration gave up after 2.0 seconds, the waiting `SELECT` finished at the same moment, and the database was still at `0003`. |
| The driver waits at least 2 seconds to connect, whatever the setting. | The connect timeout is whole seconds, and the documentation says so. |
| From the host, a network cut could not be seen: Docker Desktop's port forwarding answers TCP on the container's behalf. | The keepalive probe ran its client in a container on the database's own network: with the service's settings, the two queries failed 25 and 26 seconds after the cut. |
| A paused database container holds up queries already sent. New connections failed after 5.0 seconds, but a query on an open connection waited for the whole 20-second pause. | A known gap, documented: only the client could keep that deadline, and that needs asynchronous database access. |

**Decided against.**

- **Limits on the database role** (`ALTER ROLE webhooks SET statement_timeout = …`). They would
  also cut short an operator's maintenance statements, and would live outside the code and its
  tests.
- **`transaction_timeout`** (PostgreSQL 17). The service's transactions are two to four short
  statements, which the statement and idle limits already bound, and it ends the whole session
  rather than the statement.
- **A database check in `/health`.** See experiment 2.
- **Refusing to start the API against an old schema.** It must stay up to answer `/health` and
  `/ready`, and readiness already keeps traffic away.
- **Requiring the exact schema revision.** Old code keeps serving while a migration runs during a
  deploy; with an exact match, every deploy would make it unready.
- **Retrying a migration by itself after a lock timeout.** The migration should fail clearly. The
  deploy step that runs it can retry, in 5.4.
- **A deadline kept by the client on every query.** It would need asynchronous database access
  with cancellation, for the one case that monitoring the database covers.
- **A separate lock timeout for migrations.** One limit for every lock wait is easier to reason
  about, and requests queued behind a migration give up on their own after that long anyway.

**Experiments.**

1. **Leave a transaction open.** With the API running, and the `carrental` producer from the
   [quick start](../README.md#quick-start), open `psql` with
   `docker compose exec db psql -U webhooks` and leave this transaction open:

   ```sql
   BEGIN;
   INSERT INTO deliveries (id, producer_id, event_type, payload, idempotency_key)
   SELECT gen_random_uuid(), id, 'booking.confirmed', '{}', 'stuck-1'
   FROM producers WHERE name = 'carrental';
   ```

   Submit an event with `Idempotency-Key: stuck-1`: it gets `503` after about 2 seconds, while
   other keys still work. Run `ROLLBACK;` in `psql`, then submit again: `202`. *Why does the API
   give up after 2 seconds instead of waiting for the lock, and why must the lock timeout be
   shorter than the statement timeout?*

   The waiting request cannot know whether the other transaction will end in a millisecond or
   never; in `psql` it belongs to a person, who may have gone to lunch. While it waits, the
   request holds one of the API's threads and one of its 15 pooled connections, and so does every
   retry of it. Once the waiting requests hold every pooled connection, all other requests, whatever
   their key, wait for a connection too, and fail after the pool timeout, which used to be 30
   seconds. One stuck transaction has become an outage. With a limit, the request gives up, its
   `INSERT` is cancelled, so nothing was stored, and the `503` with `Retry-After` tells the producer
   to try again later with the same key. Giving up early keeps the damage to the one key: that is
   backpressure. The `psql` session itself has no limits, because the service's settings apply only
   to the service's own connections, so the service has to protect itself rather than count on
   everyone else behaving. As for the order: time spent waiting for a lock counts towards the
   statement timeout, so a lock timeout that is not shorter would never be reached. Two separate
   limits also make the error say which one ran out: `lock timeout` means something is held by
   someone, and `statement timeout` means the database is slow. They call for different fixes.

2. **Stop the database.** With the API and a worker running, run `docker compose stop db`, then
   `curl -i localhost:8000/health` and `curl -i localhost:8000/ready`, and read the worker's log.
   Run `docker compose start db` and check both again. *Why two endpoints? What would go wrong if
   `/health` checked the database too?*

   They answer different questions, for different decisions. Liveness asks whether the process is
   broken in a way that only a restart fixes, such as a deadlock. Readiness asks whether it should
   get requests right now. An orchestrator restarts a process that fails liveness, and stops sending
   traffic to one that fails readiness. A database outage is a readiness problem: every API
   instance is fine, and restarting them cannot bring the database back. If `/health` checked the
   database, an outage would fail every instance's liveness at once, and the orchestrator would
   restart them all, again and again while the outage lasts. Requests in flight would be dropped,
   each restart would take time, and when the database came back, every instance would reconnect
   at the same moment, against a database that had only just recovered. A partial outage would
   become a total one, and recovery would be slower. With two endpoints, the instances stay up,
   answer `503` quickly, report themselves not ready, and serve again the moment the database is
   back. In the probe, `/ready` went from `200` to `503` within milliseconds of the stop and back to
   `200` once the database was up, while `/health` stayed `200` throughout, and the worker logged a
   database error on each poll and then carried on by itself. A readiness check must also be
   bounded itself: one that hangs would be as useless as none, which is why it uses the pooled
   connections, with their limits.

3. **Run a migration behind a long transaction.** On a throwaway database:

   ```bash
   docker compose exec db createdb -U webhooks webhooks_queue
   export DATABASE_URL=postgresql+psycopg://webhooks:webhooks@localhost:5433/webhooks_queue
   uv run alembic upgrade 0003
   uv run webhook-worker   # exits: the schema is at 0003, and it needs 0004
   ```

   In a second terminal, open `docker compose exec db psql -U webhooks -d webhooks_queue` and leave
   a transaction open: `BEGIN; SELECT count(*) FROM deliveries;`. Back in the first, run
   `uv run alembic upgrade head`: it gives up after 2 seconds. To watch the queue form, give the
   migration a long lock timeout,
   `DATABASE_LOCK_TIMEOUT_SECONDS=60 DATABASE_STATEMENT_TIMEOUT_SECONDS=120 uv run alembic upgrade head`,
   and while it waits, run `SELECT count(*) FROM deliveries;` in a third `psql`: it waits too. End
   the open transaction with `COMMIT;`, and both finish. Remove the database with
   `docker compose exec db dropdb -U webhooks webhooks_queue`. *The migration would succeed if it
   simply waited. Why make it give up?*

   Because of what happens to everyone else while it waits. PostgreSQL grants the locks on a table
   in the order they were asked for. The migration's `ALTER TABLE` needs an exclusive lock, which
   conflicts with everything, reads included, so it waits for the open transaction to end. The
   third session's `SELECT` needs only a shared lock, which does not conflict with the open
   transaction, but it does conflict with the exclusive lock waiting ahead of it, and PostgreSQL
   does not let it jump the queue; otherwise a steady stream of reads could keep the migration
   waiting forever. So the `SELECT` waits behind the migration, which waits behind the open
   transaction. The migration would take milliseconds once it had its lock: the waiting is the
   outage. For as long as one forgotten transaction stays open, every query on `deliveries` stops,
   the API's and the workers' alike. The service's own lock timeout makes each of those queries give
   up after 2 seconds, but the service is still down while the migration waits. A lock timeout on
   the migration caps that at 2 seconds: it gives up, the queue drains, and because PostgreSQL runs
   schema changes in a transaction, nothing is left half done. Run it again, or first find and end
   the long transaction with the blocking-sessions query in the
   [user manual](USER_MANUAL.md#checking-health-with-sql). The worker that refused to start at
   `0003` shows the other side: code must not run ahead of its schema.

**Lesson.** A wait without a limit is an outage waiting for its trigger: one forgotten transaction,
one frozen process, one cut cable. Giving each wait a limit is half the work. The other half is
deciding what happens when it runs out: a `503` the producer can retry, a session the database
ends, a migration that is run again, an instance that says "not ready" rather than "dead". And a
limit only counts once it has been run into on purpose, by a test or a probe; the one wait that
could not be limited is written down.

## Milestone 5.3: observability and operations

**Goal.** Make the service answer three questions without anyone reading its code or its tables:
is anything late, why did this delivery fail, and what happened to this one event? And give
operators safe commands for the two jobs they did by hand: sending failed deliveries again, and
deleting old ones.

**Why.** Before the change:

- The API's only line per request was Uvicorn's access log,
  `INFO: 127.0.0.1:54630 - "POST /deliveries HTTP/1.1" 202 Accepted`: no producer, no delivery ID,
  and nothing that linked it to the worker's attempts.
- The backlog could only be seen with SQL. With every worker stopped, nothing logged anything: the
  process that would have complained was the one that was gone.
- During a database outage the worker logged the same line on every poll: 60 a minute, 3,600 an
  hour.
- Replaying meant writing SQL by hand, and the manual had to warn that `attempt_count` was not
  reset, so a delivery that had run out of attempts got exactly one more.
- Nothing was ever deleted.

**What was built.**

- Logs as text or JSON (`LOG_FORMAT`, `LOG_LEVEL`). Each of the service's lines carries fields:
  `delivery_id`, `attempt`, `outcome`, `status`, `producer`, `duration_ms` and more. Every
  answer has an `X-Request-ID`, the caller's if it is usable, and every line logged during the
  request carries it. Bodies, API keys and secrets are never logged.
- `webhook-api`, which starts Uvicorn with the service's logging, so with JSON every line is JSON.
  The API logs each request itself, with its route, producer and request ID, in place of
  Uvicorn's access log.
- Prometheus metrics on ports of their own, never the API's: the API's on 8001, with requests by
  route template, submissions per producer, and the queue read from the database; each worker's on
  8002, with attempts by outcome and error category, their durations, finished deliveries,
  delivery latency, discarded results and loop errors. A taken port gives a warning, not a crash.
- Worker log lines for expired claims, and database outages logged when they start, once a
  minute, and when they end.
- `webhook-admin replay`, by ID or by failure time and producer, and
  `webhook-admin purge [--dry-run]`, with `RETENTION_DAYS`.
- Migration `0005`: `attempt_base`, so a replay gives a new set of attempts while the history keeps
  its numbering, and an index for finished deliveries.
- Six alert rules and a set of queries in the manual, loaded into a real Prometheus that scraped
  the service, and accepted by `promtool`.
- A seventh demo scene: a backlog seen through the metrics, and a rejected delivery replayed.
- 33 more tests, 131 in all. Thirty more hand mutations, one per safeguard, each made a test fail.

**Found while building.**

| Finding | What changed |
|---|---|
| A labelled counter appears at its first increment, so Prometheus never sees it at 0, and `increase()` cannot count that first step. With a real Prometheus, several failed deliveries showed an increase of 1.5. | The worker creates every known label combination at 0 when it starts. Three failures then showed 3.2. A test reads a fresh process's counters. |
| A replay gave a new set of attempts, but the retry delay still counted from the first attempt. A delivery replayed after 8 attempts would have waited about 43 minutes, then an hour, between its new ones. | The delay counts from `attempt_base` too. A test checks that the second attempt after a replay waits twice the base delay. |
| A worker's metrics vanish when it stops: with the worker stopped, its `/metrics` refused connections while the API reported 3 due deliveries, the oldest waiting 3.05 seconds. | The queue is measured in the API, from the database. |
| A custom Prometheus collector is collected once when it is registered, unless it describes itself. The queue's collector would have queried the database while the API started. | `QueueCollector.describe()` lists its metric names. |
| Labelling requests by path would make a series per delivery, from `GET /deliveries/{id}`. | The route template, read once routing is done, and `none` for a request answered before it: an unknown path, or a body refused by its `Content-Length`. The middleware runs outside the body limit, so those are counted too. |
| `/metrics` on the API's port would show every producer's submission counts to any producer, against 5.1's isolation. | Ports of their own, on `127.0.0.1` by default. A test checks for `404` on the API's port. |
| Purging a delivery frees its `Idempotency-Key`: in the live run, the same request after a purge was stored as a new delivery, without `Idempotent-Replayed`. | The rule for `RETENTION_DAYS`, and the third experiment. |
| pytest's `capsys` gives each test phase a new stream and closes the old one, so a log handler set up in a fixture wrote to a closed stream. | The tests' JSON-log fixture gives the handler a stream of its own, and every test removes the service's handler afterwards. |

**Decided against.**

- **A replay endpoint,** which the original plan named. `webhook-admin` already works with
  database access, the operator's boundary; an endpoint would need an administrator credential
  and widen what the API exposes.
- **`/metrics` on the API's port.** See above.
- **A logging library** such as structlog. Python's `logging` and a small formatter cover the
  service's lines and Uvicorn's.
- **Logging bodies,** even at `DEBUG`. See experiment 2.
- **Delivery IDs as metric labels.** They belong in the logs.
- **Resetting `attempt_count` on replay.** Attempt numbers are unique per delivery, so reusing one
  would break every claim, and the history would lose its order.
- **Copying a failed delivery to replay it.** A new ID is a new `webhook-id`, which the receiver
  could not recognize.
- **Replaying delivered deliveries.** Resending what the receiver accepted is a different feature,
  with different risks.
- **A purge thread in the worker.** A scheduled command runs once, exits, and reports what it did.
- **Expiring idempotency keys apart from their deliveries.** The key and the delivery are one row,
  and one retention rule is easier to reason about.
- **`CREATE INDEX CONCURRENTLY` and `NOT VALID` in migration `0005`.** They are right for large
  tables, where a plain index build blocks writes. These tables are small, and the plain forms
  run inside the migration's transaction.
- **Distributed tracing** with OpenTelemetry. The request ID and the delivery ID already connect
  the processes; a trace across the queue would need its context stored in every row.

**Experiments.**

1. **Watch the backlog grow.** With the API and a worker running, stop the worker with Ctrl+C,
   submit three events, and run `curl -s localhost:8001/metrics | grep webhooks_queue` a few
   times over a minute. Then start the worker again. *Why alert on how long the oldest due delivery
   has waited, rather than on how many are due, or on a worker being down?*

   Because it measures what the service promises, and nothing else. A receiver cares how late its
   events are, and the oldest due delivery's age is exactly that, in seconds, so the threshold is
   stated in the promise's own terms: page someone when an event that could be sent has waited
   five minutes. It also fires whatever the cause, including causes nobody listed: every worker
   stopped, workers alive but stuck on a lock, too few workers for a burst, a bug in the claim
   query. That is the case for alerting on symptoms rather than causes: a list of causes is never
   complete. A count of due deliveries has no good threshold. A hundred may be a normal minute at
   peak, and five can be a stall at night, so the alert either fires at every peak or misses quiet
   outages. "A worker is down" is a cause, and a poor one: it fires when one of three workers stops
   and the other two cope, which is no emergency, and stays silent when every worker is up but
   stuck. In the experiment the age grows by a second every second while the worker is stopped, and
   drops to 0 within a poll of its restart. Two details make it work. Only due deliveries count:
   one waiting for its retry is not late, so a receiver outage, which the retries are there for,
   pages nobody; the alert on the failure rate covers it. And the API reads it from the database,
   because the worker that should report the backlog is the one that is gone: in the experiment,
   its own `/metrics` refused connections. A process that is down cannot say so; measure from
   somewhere that is up.

2. **Follow one event through the logs.** Start the API and a worker with their logs saved:
   `LOG_FORMAT=json uv run webhook-api 2> api.log` and
   `LOG_FORMAT=json uv run webhook-worker 2> worker.log`. Submit an event with
   `-H 'X-Request-ID: checkout-4711'` and a guest's name in its data. Then find everything about it:

   ```bash
   jq -c 'select(.request_id == "checkout-4711")' api.log
   jq -c --arg id "<delivery_id>" 'select(.delivery_id == $id)' api.log worker.log
   grep -c "<the guest's name>" api.log worker.log
   ```

   *Why fields instead of sentences, and why log the IDs but never the event's data?*

   A sentence is for a person reading one line; a field is for a machine searching millions.
   With fields, everything about a delivery is an exact match on `delivery_id`, how many attempts
   timed out in the last hour is a count by `error_category`, and the slowest requests are a sort
   on `duration_ms`. With sentences, each question needs a regular expression, and each one breaks
   the day someone rewords a message. The message stays, so a person reading a terminal loses
   nothing. Two IDs are needed because the work crosses a queue: the request has ended, with its
   `202`, before any worker starts, so no worker line can carry the request ID. The API's
   `delivery_stored` line carries both, and links them. The request ID can reach one hop further
   back: if CarRental logs the same ID, one search finds the booking, the API's request and every
   attempt. As for the data, the guest's name appeared 0 times, by design. Event data belongs to
   the producer and is often personal: names, phone numbers, addresses. A database row has access
   control, backups that expire, and a purge. A log line is copied to a collector, an index and
   their backups, kept for months, and read by everyone who debugs anything; deleting a person's
   data from every copy is close to impossible, which under the GDPR is a legal problem, not only an
   untidy one. Bodies are also large, up to 64 KB here, and would multiply the log volume. And the
   log never needs them: the ID finds the data in the database, through `GET /deliveries/{id}` as
   its producer, where access is checked. API keys stay out for the same reason, and a stronger
   one: the producer's name identifies the caller, while the key would let anyone who reads the log
   become that caller.

3. **Purge too early.** Submit an event with `Idempotency-Key: booking-99` and let it be
   delivered. In `psql`, make it look old:

   ```sql
   UPDATE deliveries SET updated_at = now() - interval '31 days'
   WHERE idempotency_key = 'booking-99';
   ```

   Run `uv run webhook-admin purge --dry-run`, then `uv run webhook-admin purge`, then submit the
   same request with the same key again. *What happened, and why must `RETENTION_DAYS` be longer
   than any producer retries?*

   The repeated request got `202` with a new delivery ID and no `Idempotent-Replayed` header, and
   the receiver gets it as a new event, with a new `webhook-id`. The service's memory of an
   idempotency key is the delivery row itself, through the unique index on
   `(producer_id, idempotency_key)`: delete the row and the key is forgotten. That is harmless if
   the producer never sends the request again, and harmful if it might. Picture CarRental's
   outbox relay stuck for a week behind a bug, then fixed: it resends its backlog, each event with
   its original key, as it should. Any event whose delivery was purged in the meantime is stored
   again and sent with a new `webhook-id`, and the receiver's duplicate check, which goes by
   `webhook-id`, cannot catch it. A customer gets a second booking confirmation. So retention
   must outlast the longest time a producer may keep resending a request. The same rule holds one
   hop further on: a receiver must remember `webhook-id`s for as long as the service may resend
   them, which, with replays, is until the delivery is purged. Every layer that drops duplicates
   must remember longer than the layer before it may retry. The purge only deletes finished
   deliveries, never pending or processing ones, so it cannot lose an event on its way; it can
   only forget events that already arrived or failed.

**Lesson.** A service is only as reliable as what its operators can see and do. Observability is
designed like any other feature: decide the questions first, then record exactly what answers
them, from a place that is still up when things fail, such as the queue read from the database
rather than from the worker that died. Fields, not prose; IDs, not data; labels from small sets;
counters that exist before their first event. The commands that repair things keep the same
guarantees as the rest: a replay keeps the identity the receiver checks, and a purge must not
forget what a producer may still repeat.

## Milestone 5.3.1: review fixes

**Goal.** Answer a second AI review, by Perplexity. Decide what a receiver outage does, keep a
replay from flooding a receiver that has just recovered, turn the warning about purged
idempotency keys into a rule the service enforces, and let any reader rerun the checks these
documents describe.

**Why.** The review read the code at milestone 5.3 and found:

- With 8 attempts, a delivery gave up about 21 minutes after its first. A receiver down for an
  hour turned every delivery into `failed`, waiting for an operator.
- A replay made every chosen delivery due at once, so the workers sent a receiver that had just
  recovered its whole backlog as fast as they could.
- Purging a delivery frees its `Idempotency-Key`, and only a sentence in the manual kept
  retention longer than producers' retries.
- A reader could not check several claims: the mutation counts, the alert rules evaluated by
  Prometheus, the signatures accepted by the official libraries, and the 25 seconds it takes to
  notice a dead network.
- CI pinned one action by SHA and another by tag, with no type checker or dependency audit. That
  is left to 5.4, which changes CI anyway.

**What was built.**

- `MAX_ATTEMPTS` defaults to 33: ten attempts in the first 85 minutes, then one an hour, the last
  about a day after the first. `retry.retry_window` adds up the waits, and the worker logs the
  window when it starts.
- The outage behavior, decided and written down: a schedule per delivery, no circuit breaker, and
  what that costs. See [Receiver outages](../ARCHITECTURE.md#receiver-outages).
- `webhook-admin replay --rate N`: replayed deliveries become due one after another, N a second
  (10 by default), in the order they were accepted.
- `IDEMPOTENCY_WINDOW_DAYS`, 7 days by default: how long producers may retry. Every process
  refuses to start with a `RETENTION_DAYS` shorter than it.
- `dev/mutations.py`: 79 safeguard removals, from milestone 4.1 to this one, each with the tests
  that must catch it. Those of 4.1 to 5.2 were rebuilt from the descriptions in these documents.
  A manual GitHub workflow runs them.
- Interoperability tests with the official Standard Webhooks libraries: the Python one in the test
  suite, the JavaScript one in a CI job.
- The alert rules moved to `deploy/prometheus/alerts.yml`, with `promtool` unit tests that run in
  CI.
- `dev/probes/dead_connections.py`: the network cut of 5.2, and a frozen database, as a script.
- A short note in the README on how the project was built.
- 17 more tests, 148 in all, and every one of the 79 mutations caught.

**Found while building.**

| Finding | What changed |
|---|---|
| Rebuilt as a script, the mutation "count a chunked body one chunk at a time" passed every test. Starlette's `TestClient` reads a streamed request body whole and hands the app one message, so the test that sent 4 KB chunks never sent the app a chunk. The hand check of 5.1 must have broken the counting more crudely. | A unit test feeds the body-size middleware many small messages, as a server passes on a chunked request. |
| While checking Neon for 5.4: a pooler in transaction mode does not pass the database limits through. A real PgBouncer 1.26 refused the connection, `unsupported startup parameter in options: statement_timeout`; told to ignore the parameter, it connected with every limit at 0, which means no limit, and nothing showed it. | 5.4 connects to Neon directly, and checks at startup that the limits apply. |
| PostgreSQL does not allow `FOR UPDATE` together with the window function that numbers the replayed deliveries. | The `UPDATE` checks the status again on each row it locks, so a delivery another replay took in the meantime is skipped. |
| The jitter can lengthen only the short early waits, and only shorten those at the cap: the real window is 19.5 to 24.7 hours, against 24.4 nominal. | The documents say "about 20 to 25 hours". |
| Svix retries for about a day, Stripe for up to three days. | The new default, about a day. |

**Decided against.**

- **A circuit breaker for the receiver.** It would save the attempts made during an outage and
  resume at once when the receiver answers, but every worker would read and write the shared
  breaker state on every attempt, and a wrong state would stop all delivery. With one receiver,
  the day-long window already prevents the harm that mattered. See experiment 1.
- **A retry window in hours instead of an attempt count.** The count also bounds a delivery that
  crashes every worker that sends it. The window is derived from the settings and logged instead.
- **Idempotency keys in a table of their own.** See [Retention](../ARCHITECTURE.md#retention).
- **A mutation-testing tool such as mutmut.** It generates thousands of mutants, most of them
  trivial. The named list checks exactly the safeguards these documents promise.
- **The dead-connection probe in CI.** It needs Docker networking and minute-long waits, which
  would make CI slow and flaky. It stays a script.
- **Rewriting the commit history.** The co-author lines stay, and the README says how the project
  was built.

**Experiments.**

1. **Outlast the old window.** Start the receiver, the API and a worker with
   `RETRY_BASE_DELAY_SECONDS=1 RETRY_MAX_DELAY_SECONDS=10 MAX_ATTEMPTS=12`, a day squeezed into
   about a minute and a half: the worker says it retries each delivery for about 1 min. Stop the
   receiver, submit an event, and start the receiver again after 40 seconds. The delivery is
   delivered at its next attempt, within 10 seconds. *Why give each delivery its own schedule,
   instead of pausing the whole receiver when it fails?*

   Because the schedule per delivery needs nothing shared. Each attempt reads one row, sends, and
   writes the same row; workers never coordinate, and a bug in one delivery's schedule cannot
   stop another. A circuit breaker is shared state: after so many failures, mark the receiver
   down; while it is down, claim nothing; now and then, let one attempt through as a probe; when
   that succeeds, resume. Every worker would read the breaker before each claim and update it
   after each attempt, the same row from every worker, and its edge cases are where the bugs
   live: two workers probing at once, a probe that hangs, a breaker that never closes because the
   probe went to the one broken endpoint. In exchange it saves the attempts made during an outage,
   and recovers at once, instead of within an hour. Those are real savings when attempts are
   expensive: a receiver that hangs holds a worker 5 to 15 seconds an attempt, so one worker makes
   at most 240 to 720 an hour, and a large backlog falls behind schedule. With one receiver and
   modest traffic, the damage that mattered was simpler: every delivery failing during an
   outage of an hour or two. A long enough window prevents that with no new moving parts. The
   breaker is the right tool once there are several receivers, where one receiver's outage must
   not slow the deliveries to all the others.

2. **Replay a backlog at a rate.** Switch the test receiver to reject (`curl -X PUT
   localhost:9000/mode/reject`), submit 20 events, and wait until they are `failed`. Switch it
   back to ok, then run `uv run webhook-admin replay --failed-since <a minute ago> --rate 2` and
   watch the receiver's log: the events arrive about two a second, in the order they were
   submitted. Do it again with `--rate 1000`. *Why replay at a rate, and why in the order the
   events were accepted?*

   A receiver that has just recovered is at its weakest: cold caches, a database still catching
   up, maybe its own backlog. Ordinary retries reach it spread out, because the jitter scatters
   them. A replay is synchronized by construction: one command makes every chosen delivery due at
   the same instant. With several workers, the receiver gets as many requests at once as there
   are workers, back to back, until the backlog is gone, which can knock it over again: a
   thundering herd that the operator caused. A rate turns the burst into a stream at a pace the
   operator chooses. It is computed in the database, in the same statement that replays them, so
   it holds whichever worker sends each delivery. The order costs nothing and helps: the service
   promises no order, but a receiver that shows events in the order they arrive will now show them
   roughly as they happened, instead of in whatever order the failures were found.

3. **Try to purge keys too early.** Run `RETENTION_DAYS=3 uv run webhook-admin purge --dry-run`.
   It refuses: `RETENTION_DAYS must be at least IDEMPOTENCY_WINDOW_DAYS`. Start a worker with the
   same setting: it refuses too. *Why refuse to start, instead of warning, and why in every
   process?*

   Because the mistake would be irreversible and silent. A purge with too short a retention
   deletes keys that producers may still retry with; the next retry is stored as a new event and
   sent with a new `webhook-id`, and no receiver can tell it is a copy. Nothing fails; a customer
   simply gets a second confirmation, days later. A warning in a log would be read, if ever,
   after the purge had run. A setting that cannot be valid should stop the process before it does
   anything, as the lock timeout rule of 5.2 does. Checking it in every process means a
   misconfigured deployment fails when it starts, while someone is watching the deploy, rather
   than at three in the morning in a scheduled purge. The window itself is a promise to
   producers, like Stripe's 24-hour idempotency keys: the service remembers a key at least this
   long, and a producer must not retry later.

**Lesson.** A claim is only as good as a reader's ability to check it. Turning the hand checks
into scripts found a test that could never fail, which rereading had not. And a default is a
decision: 21 minutes of retries was what the formula happened to give, not a choice. Now the
window is chosen, written down, logged at startup, and its cost is measured.

## Milestone 5.4: deployment

**Goal.** Run the service on the internet, for free, without weakening any guarantee: the API, a
worker and the test receiver on Render's free web services, the database on Neon's free plan, and
migrations before every deploy. Also the CI hardening that the second review asked for.

**Why.** Four facts, checked against the providers' documentation in December 2026, shaped the
plan:

- **Render's free plan has web services only.** They sleep after 15 minutes without a request,
  and take about a minute to wake. Background workers, cron jobs and pre-deploy commands need a
  paid plan. So the worker shares the API's container and sleeps with it, and migrations run in
  CI, before Render deploys.
- **Neon's free plan gives 100 compute-hours a month,** about 400 hours at its smallest size, and
  suspends the database after 5 minutes without activity. Sleeping with the service keeps it
  within the allowance.
- **Neon's pooled connection string goes through PgBouncer,** which refuses the database limits or
  drops them without a word (see [5.3.1](#milestone-531-review-fixes)). The service needs the
  direct one, and must notice if it does not get it.
- **Render's health check is liveness and readiness at once:** after 15 seconds of failures it
  stops sending traffic, and after 60 it restarts the instance. So it uses `/health`, as 5.2
  decided: a database outage must not restart the API.

**What was built.**

- A `Dockerfile`: uv installs the locked dependencies and the service into a virtual environment,
  which is copied into a clean image with no source tree, running as a user without privileges.
  Base images are pinned by digest. A `.dockerignore` lets in only what the image needs, so `.env`
  never reaches a build.
- `webhook-api-and-worker`, the image's command: the API and a worker as two child processes, each
  the same as when started alone. It passes `SIGTERM` and Ctrl+C on to both, once, as `SIGTERM`,
  and stops both when either stops, so that Render restarts the pair.
- `render.yaml`, a Blueprint with two free web services in Frankfurt, next to the Neon database:
  `webhook-delivery` and `webhook-receiver`. Render deploys a commit only once all its GitHub
  checks pass, checks `/health`, and gives the processes 60 seconds to stop. Secrets are asked for
  when the Blueprint is applied.
- **Every new database connection checks that PostgreSQL applies the limits** the service sends
  with it. A pooler that refuses them, or drops them, stops the worker at startup and the
  migrations at once, makes `webhook-admin` explain instead of printing a traceback, and makes the
  API answer `503`, with `/ready` giving the reason and the fix: use a direct connection.
- `DATABASE_URL` as hosts give it, starting with `postgresql://` or `postgres://`.
- The API listens on `$PORT`, waits up to 20 seconds for its requests when stopping, and handles
  at most `MAX_CONCURRENT_REQUESTS` (40) at once: one more gets `503` at once, with
  `Retry-After`. `/health` is not counted, and no longer needs a thread.
- The test receiver moved into the package as `webhook-receiver`, to run on the internet: `/health`,
  `$PORT`, a token (`RECEIVER_TOKEN`) for `/received` and `/mode`, a refusal to listen beyond this
  machine without secrets and a token, and at most 1,000 webhooks kept.
- `compose.yaml` profiles: `app` runs migrations, the API, a worker and the receiver from the
  image; `observability` adds Prometheus with the alert rules.
- `deploy/smoke_test.py`: submit an event, follow it until delivered, and ask the receiver whether
  it arrived. CI runs it against Compose; it is also the check after a deploy.
- CI: actions pinned by commit; `mypy --strict`; `pip-audit` on the packages the service runs
  with; the image built and smoke-tested; `render.yaml` checked against Render's schema; the
  Prometheus configuration checked; and the `migrate` job. Dependabot proposes updates for the
  Python packages, actions, images and the JavaScript test library.
- `dev/probes/pooler.py`: the service's processes against a real PgBouncer, refusing and dropping.
- [`docs/DEPLOYMENT.md`](DEPLOYMENT.md): the first deployment step by step, how changes are
  deployed, operations, rollback and troubleshooting.
- 22 more tests, 170 in all, which also pass on PostgreSQL 17. 104 mutations, 25 of them new, all
  caught.

**Found while building.**

| Finding | What changed |
|---|---|
| Neon's proxy passes `options` on to PostgreSQL on a direct connection, dropping only its own flags (`proxy/src/compute/mod.rs` in Neon's repository). On a pooled one, PgBouncer refuses them, and the proxy adds "Please use unpooled connection". | The direct connection string, and the check on every connection, which turns either pooler behavior into an error that names the fix. |
| A sleeping free Render service held a `POST` from a program for 48 seconds, then the application answered it. A browser got a `503` loading page with `Retry-After: 5` at once. Measured on CarRental's free backend. | A webhook is never answered by a placeholder `200`, so "delivered" stays true. Producers must wait at least 90 seconds, or retry. |
| After the mutation run of 5.3.1, the next local test run imported a mutated `REQUIRED_REVISION`. The mutation, `"0005"` to `"0004"`, had the same size, and was caught and undone within one second, so its `.pyc` matched the restored file's size and modification time, which Python counts in whole seconds. | The mutation runner turns off writing bytecode. The stale files were deleted. |
| Uvicorn, once stopped cleanly by `SIGTERM`, raises the signal again, so its parent sees it killed by `SIGTERM`, exit status 143. | The supervisor counts that as a clean stop. |
| The first supervisor passed the signal on twice: in the signal handler, and after its loop. A mutation that removed the first survived, because the second covered it. | The handler only records the request to stop; the loop does the rest. |
| `mypy --strict` found 12 errors in 3 files. None failed at runtime: a `str` where an `ErrorCategory` was expected, which Pydantic converted; `rowcount` on a result type that does not declare it; a variable holding first a query, then a subquery. | Explicit conversions, a typed cast, separate variables. |
| The check after connecting starts a transaction. Left open, the connection's first statements ran inside it, and switching it to autocommit failed. | The check ends its transaction. A test checks that a new connection is idle. |
| Render may suspend a free service that starts "an uncommonly high volume of traffic" itself. | A poll a second while awake is not that, but it is why the worker does not poll faster. |

**Decided against.**

- **Uvicorn's `--limit-concurrency`.** It counts open connections, idle ones included, which a
  proxy in front may keep open by the dozen, and its `503` has no `Retry-After`. The middleware
  counts requests.
- **The worker as a thread of the API process.** Only the main thread receives signals, so the
  worker's clean stop and startup checks would need rewriting. Two processes keep both as they
  are, and keep them the same as on a paid plan.
- **Setting the limits with `SET` when the startup options are dropped.** Behind a transaction
  pooler, the next transaction may run on another server connection, so the `SET` would apply to
  one connection and leak to whichever client uses it next.
- **Migrations when the container starts.** During a deploy two instances overlap and would race,
  and a migration waiting for a lock would hold up the start. CI runs them once, before the deploy.
- **Keeping the service awake with pings.** It would use about 720 of the workspace's 750 free
  hours, and keep Neon awake past its allowance.
- **`/ready` as Render's health check.** Render restarts an instance that fails it for a minute,
  which does not cure a database outage.

**Experiments.**

1. **Point the service at a pooler.** Run `uv run python dev/probes/pooler.py`. It starts
   PostgreSQL and PgBouncer in containers, and runs the worker, `webhook-admin`, the migrations
   and the API through PgBouncer, first as it comes, then told to ignore the limits. Every process
   refuses, for example: `The worker cannot start: the database does not apply the time limits
   the service sets on its sessions (statement_timeout is 0 ms, not 5000 ms; ...). DATABASE_URL may
   point to a connection pooler ... Use a direct (unpooled) connection.` *Why refuse to run,
   rather than run without the limits, or set them after connecting?*

   Because "every wait has a limit" is a guarantee, and a guarantee that can vanish without a
   sign is not one. Through the pooler that drops them, the service would work perfectly until the
   day a lock was held too long: then requests and workers would pile up, as before 5.2, and
   nothing would say why. Setting them after connecting does not work behind a pooler in
   transaction mode: each transaction may run on a different server connection, so a `SET`
   changes one connection, which then passes the setting to another client. And a pooler that
   refuses them looks like an outage: a worker waiting forever, and `/ready` saying "unavailable
   or too busy". So the service checks what PostgreSQL actually applies, on every new connection,
   and fails at startup, while someone is watching the deploy, with the fix in the message. On
   Neon the fix costs nothing: the direct connection string, and Neon's own limit on connections
   is far above what one API and one worker open.

2. **Stop half of the pair.** Start `uv run webhook-api-and-worker`, find the worker's process
   with `ps --ppid <its pid>`, and stop it with `kill <worker pid>`. The worker stops cleanly, and
   then:

   ```text
   23:50:06 [worker] stopping after the current delivery
   23:50:06 [worker] stopped
   23:50:07 [api-and-worker] the worker exited with status 0, so the API is stopped too
   23:50:07 [api] Shutting down
   23:50:07 [api-and-worker] stopped
   ```

   It exits with status 1. Start it again and press Ctrl+C: both stop, with status 0. *Why stop the
   API when the worker stops, even cleanly, instead of restarting the worker inside the
   container?*

   Because restarting is the platform's job, and it does it better: it counts restarts, shows
   them, backs off, and gives up on a deploy that cannot start. A supervisor that restarted the
   worker itself would hide all of that. A worker that can never start, say against an old schema,
   would restart forever inside a container that looks healthy, while the API next to it went on
   accepting events that nobody delivered: every `202` a promise nobody keeps. Stopping both turns
   it into what it is, a service that is down, and Render restarts the pair or shows the failed
   deploy. Status 0 counts as a failure too: nothing in the pair should stop unless asked, so a
   clean exit means something stopped it from outside, and the pair is no longer whole.

3. **Fill the API.** Start `MAX_CONCURRENT_REQUESTS=2 uv run webhook-api`, and in `psql` hold the
   producer's row: `BEGIN; SELECT 1 FROM producers WHERE name = 'carrental' FOR UPDATE;`. Each
   `POST /deliveries` now waits, because storing a delivery checks its producer. Send five at
   once, each with its own key, and `GET /health` meanwhile:

   ```text
   GET /health -> 200 in 4 ms, while the API is full
   POST 0: 503 at 2.09 s  Storage is unavailable or too busy, so it is not known whether the delivery was stored. Retry with the same Idempotency-Key.
   POST 1: 503 at 2.15 s  Storage is unavailable or too busy, so it is not known whether the delivery was stored. Retry with the same Idempotency-Key.
   POST 2: 503 at 0.22 s  Too many requests are in progress, and this one was not read. Retry later.
   POST 3: 503 at 0.32 s  Too many requests are in progress, and this one was not read. Retry later.
   POST 4: 503 at 0.42 s  Too many requests are in progress, and this one was not read. Retry later.
   ```

   *Why answer `503` at once, instead of letting requests wait for a thread?*

   Because a wait without a limit is what 5.2 removed, and the line for a thread was the last one
   left. Each request beyond the threads would wait in memory for as long as the overload lasted,
   so answers would get slower for everyone, a producer would time out and retry, adding to the
   line, and nothing would show it. A refusal is fast, honest and cheap: the producer retries
   later with the same key, as after any `503`, and this time the service knows nothing was
   stored, because it did not read the request, which the two answers above say differently. And
   `/health` stays out of the count, on the event loop, because a host that cannot reach it
   restarts the service, which would turn an overload into an outage.

**Lesson.** Deploying is where the assumptions show. Each platform fact, a free plan without
workers, a pooler between the service and its database, a proxy that holds requests while a
service wakes, changed a guarantee unless the code checked for it. The service now checks what it
depends on, the limits on each connection and the order of migrations and code, instead of
trusting the configuration to be right.

## Milestone 5.4.1: review fixes

**Goal.** Answer a third AI review, by Perplexity, of milestone 5.4, before the first
deployment: make the documents promise only what the free deployment delivers, turn the rule
that migrations keep the previous release working into a check, and tidy up CI. Also take
Dependabot's first updates.

**Why.** The review read the code at 5.4 and found:

- Guarantee 5 promised the last attempt about a day after the first, but on the free deployment
  the worker sleeps with the service, and the README did not say so. The storage of Neon's free
  plan was given as 0.5 GB; Neon's pages say 1 GB per project.
- "Every migration keeps the previous release working" was only a convention: nothing would stop
  a migration that drops a column. And the `migrate` job passed, green, when it had no database
  to migrate.
- A receiver that hangs costs a worker up to about 15 seconds per due delivery, the real design
  limit; and the combined container lets a crash-looping worker take the API down. Both are
  deliberate, and need explaining rather than changing.
- The README said Python 3.12+, while CI and the image use 3.13; CI fetched Render's schema at run
  time; the metrics are off in production; and the README's first sentence named CarRental as a
  producer, which it is not yet.

**What was built.**

- `tests/unit/test_migrations.py`: it reads the `upgrade()` of every migration from 0005 on, and
  fails on an operation that would break the previous release while it still runs: dropping or
  renaming a table, column, index or constraint; changing a column's type; making a column
  `NOT NULL`, or adding one without a server default; adding a unique, check, foreign-key or
  primary-key constraint, or a unique index; and raw SQL that alters, drops or renames. A
  migration may still do it if it says why that is safe, in `safe_for_previous_release`; 0005
  does, for its check constraint.
- CI: tests on Python 3.12 and 3.13; a warning, **Production database not migrated**, when the
  `migrate` job has no secret; Render's schema fetched with retries, and a warning instead of a
  failure when render.com cannot be reached; `promtool` on Prometheus 3.16, as in Compose.
- Dependabot: setup-uv 10.4.1, Prometheus 3.16 and uv 0.13 merged; PostgreSQL 19 closed, with
  every new major version of `postgres` ignored; Python 3.15 in the image left open, for a move
  that changes `.python-version` and CI together. Dependabot then closed it itself: its cooldown
  skipped the recently pushed 3.14 and 3.15 tags, so it took 3.13 for the latest.
- Documents: the README's opening, guarantees and highlights; DEPLOYMENT.md rechecked against
  Render's and Neon's pages, with measured sizes, what decides which commits Render deploys, and
  secrets that stay out of shell history; ARCHITECTURE.md on head-of-line blocking, on what a
  circuit breaker would add, and on expanding before contracting.
- 25 more tests, 195 in all, passing on Python 3.12 and 3.13. 113 mutations, 9 of them new, all
  caught.

**Found while building.**

| Finding | What changed |
|---|---|
| Neon's free plan now gives 1 GB of storage per project, 20 GB per account: the review was right. Neon never pauses an idle project; using up the 100 CU-hours or the 5 GB of data sent suspends it until the next month. New projects get PostgreSQL 18. | DEPLOYMENT.md, rechecked against Neon's pages of November 2026. |
| Measured: the service's container uses about 150 MB of the free instance's 512 MB, the receiver's about 50 MB; a delivered event takes about 0.8 KB with its attempt, so 1 GB holds about a million; an idle worker reads about 2 MB an hour from the database. | In DEPLOYMENT.md. The purge keeps history short; it is not needed for space. |
| Render deploys a commit only if every check on it passed, and GitHub attaches Dependabot's update jobs to commits on `main` too: eleven Dependabot checks sat on 5.4's commit next to CI's six. A failed one would hold the deploy. | Documented, with the way out. |
| Merging three pull requests at once cancelled one `migrate` job: GitHub keeps one waiting job per concurrency group and cancels the older one. Render skips that commit and deploys the newest, which contains it. | Documented as intended behavior. |
| Render applies a pushed `render.yaml` through its Blueprint sync, and its documentation does not say that this waits for the checks. | Keep `render.yaml` changes out of commits that add migrations. |
| A full Neon database raises `DiskFull`, an `OperationalError`, so the API answers `503` and the worker retries, as during an outage. Nothing is lost. | A row in the troubleshooting table. |
| The gate, run over all five migrations, flags seven operations in 0003 and 0004, and 0005's check constraint. 0004 would have broken every submission of the release before it. | The gate starts at 0005, the first migration written after 5.2; 0005 states why its constraint is safe. |
| Dependabot moved the Prometheus image in Compose, but not the one CI's `promtool` runs from a shell command, which no ecosystem covers. | CI uses the same image, after the rule tests passed on 3.16. |

**Found while deploying.**

| Finding | What changed |
|---|---|
| Render refused the Blueprint: `maxShutdownDelaySeconds` "is not supported for free tier services". Render's documentation does not say so, and its JSON schema, which CI checks `render.yaml` against, accepts the field: only Render's own validation knows each plan's limits. | Removed. Render's 30 seconds between `SIGTERM` and `SIGKILL` are enough: the API gives its requests 20, and the worker's delivery in progress takes about 15, plus bounded database calls. |
| The first smoke test against Render stopped after 7 seconds and reported a delivery `processing`, as if that were the end. It waited only while the delivery was `pending`. In CI, an attempt to the local receiver ends between two polls 2 seconds apart, so the script never saw `processing`; on Render, the receiver was asleep and held attempt 1 until the worker's timeout. | It follows the delivery until it is delivered or failed. A unit test plays the delivery's states as on Render, and a mutation puts the old condition back: 114 mutations in all. |
| Render gave both services a suffix, `webhook-delivery-w7pm` and `webhook-receiver-886s`: the plain names already belonged to other services, which answer from their own servers, where a free name gets Render's `no-server` reply. Step 4's placeholder, `https://webhook-receiver.onrender.com/webhooks`, was one of them, and webhooks sent before step 5 would have gone there. | The placeholder is now `https://webhook-receiver.invalid/webhooks`: the `.invalid` domain never resolves, so attempts fail with `connection_error` and are retried until step 5 sets the real address. |

**Decided against.**

- **Failing the `migrate` job when the secret is missing.** It would mark every fork's `main` red,
  and the startup schema check already keeps code from serving on a schema that is behind.
- **A copy of Render's schema in the repository.** It would go stale; the live one, with a warning
  when it cannot be fetched, follows what Render accepts without making deploys depend on it.
- **A SQL migration linter, such as Squawk.** It mixes compatibility rules with locking rules, and
  reads SQL. The gate needs only compatibility, for Alembic's operations, and its rules fit in a
  page of Python with a case for each.
- **Rewriting 0001 to 0004.** They ran before anything was deployed, and changing them would
  change nothing that runs.
- **A circuit breaker,** as in 5.3.1: the features are frozen. ARCHITECTURE.md now describes what
  it would add, and when it becomes necessary.

**Experiments.**

1. **Drop a column.** Add `alembic/versions/0006_drop_last_error_category.py`, whose `upgrade()`
   runs `op.drop_column("deliveries", "last_error_category")`, and run
   `uv run pytest tests/unit/test_migrations.py`:

   ```text
   0006_drop_last_error_category.py would break the previous release, which keeps running during a deploy:
     line 15: drop_column drops a column
   Add first, and remove, rename or tighten only in a later release, once no running code needs the old shape. Such a migration must say why it is safe, in a module-level string named safe_for_previous_release. See ARCHITECTURE.md, Deployment.
   ```

   Delete the file afterwards. *Why can a column not be dropped in the release that stops using
   it?*

   Because for a few minutes both releases run. CI migrates first; Render then starts the new
   instance, and the old one serves until the new one is up, and finishes its requests after
   that. The old code still reads and writes `last_error_category`. The moment the column is
   gone, every statement that names it fails: the old instance's reads answer `500`, and its
   worker cannot save results, so its claims expire and deliveries are sent twice. The safe way
   takes two releases. Release N stops using the column, which stays, unused. Release N+1 drops
   it, and says `safe_for_previous_release = "nothing reads or writes last_error_category since
   N"`, which is true because N is the oldest release that can still be running. This is expand
   and contract, also called parallel change. A rename takes three steps: add the new column and
   write both; read the new one; drop the old one. The test does not make a migration safe. It
   makes skipping the steps a decision someone writes down, and a reviewer reads.

2. **Judge the old migrations.** Set `CHECKED_FROM = "0001"` in `tests/unit/test_migrations.py`
   and run it again. 0003 and 0004 fail; 0004 with:

   ```text
     line 69: alter_column makes a column NOT NULL
     line 70: drop_constraint drops a constraint
     line 71: create_unique_constraint adds a unique constraint
     line 76: create_foreign_key adds a foreign key
   ```

   Set it back. *What would 0004 have broken, had 4.1 been deployed, and how would it have been
   written instead?*

   Every submission. 4.1 inserted with `ON CONFLICT (idempotency_key) DO NOTHING` and knew
   nothing about producers. 0004 replaced the unique constraint on `idempotency_key` with one on
   `(producer_id, idempotency_key)`, so PostgreSQL refuses 4.1's statement before running it, as
   no constraint matches its conflict target; and the insert leaves `producer_id` empty, which
   0004 makes `NOT NULL`. The old instance would have failed every `POST` until it was replaced.
   Done safely, it takes three releases. The first adds the producers, a nullable `producer_id`
   filled in for old rows, and the new unique constraint next to the old one; its code writes
   `producer_id` but keeps the old conflict target. The second switches the conflict target to
   `(producer_id, idempotency_key)`, with both constraints still in place. Only the third
   migration makes `producer_id` required and drops the old constraint, saying that the second
   release, now the oldest running, writes `producer_id` and no longer names the old constraint.
   On a large table, `SET NOT NULL` would also be split, through a `NOT VALID` check constraint
   validated separately, to keep the table's lock short; the test does not judge locking, which
   the lock timeout bounds.

3. **Sleep through the retry window.** Start the receiver with `--mode error`, the API, and a
   worker with `MAX_ATTEMPTS=3 RETRY_BASE_DELAY_SECONDS=1 RETRY_MAX_DELAY_SECONDS=2`: it says it
   retries each delivery for about 3 s. Submit an event. Once attempt 1 has failed, stop the
   worker, as Render puts a free service to sleep; wait 20 seconds, switch the receiver to `ok`,
   and start the worker again:

   ```text
   20:31:11 Attempt 1 failed with HTTP 500; stopped the worker, as Render puts a free service to sleep. Status: pending, 1 of 3 attempts used.
   20:31:31 20 s later, far past the whole window of about 3 s, the receiver is fixed and a worker starts again.
   20:31:31 Status: delivered, after 2 attempts.
     attempt 1  +  0.0 s  retryable_failure  HTTP 500
     attempt 2  + 21.2 s  delivered          HTTP 200
   ```

   *Why count attempts rather than set a deadline, now that the worker sleeps?*

   Because a deadline measures time the service may not have spent trying. Suppose deliveries
   gave up a day after they were accepted. On the free plan, an event accepted just before the
   service fell asleep for two days would be failed when the next request woke it, after a
   single attempt, although the receiver might have been up all along: a failure nobody tried to
   avoid. A count measures effort. An attempt is counted only when a worker makes it, so sleeping
   stretches the window and never shortens it, and every `failed` delivery really was tried
   `MAX_ATTEMPTS` times. The cost is that the window has no upper bound in time: an event can
   arrive long after it happened, and receivers must remember IDs longer, which is why the
   documents now say "well over a day" for the free deployment. 5.3.1 chose the count because it
   also stops a delivery that crashes every worker; sleeping is a second reason.

**Lesson.** A rule kept only in a document lasts until the first change by someone who has not
read it. The migration rule had been written down since 5.2 and followed with care; now a test
reads every migration and asks for the reason in writing. And figures drift: the free plan's
storage doubled after it was written down. They are now dated, checked against the providers'
pages, and measured where they matter.

## Milestone 5.4.2: last review fixes

**Goal.** Answer a fourth AI review, by Perplexity, of 5.4.1 and the first deployment, then stop
polishing and start milestone 6.

**Why.** The review found two things to fix. While following a delivery, the smoke test stopped
at the first lost connection or `503`, with a traceback, though it is the only end-to-end check of
the real deployment; and the documents called the reviews "external", which reads as people. It
also called the migration test a lint, not a proof: it read only the calls written inside
`upgrade()`, so a function of the same file could hide what a migration did. Checking the review
found more, and worse:

| Found while checking | What changed |
|---|---|
| The migration test found migrations by file name, `NNNN_*.py`. The README's own command, `alembic revision --autogenerate -m ...`, names the file after a random revision ID, so every migration made as documented was skipped, and CI stayed green: experiment 2. | It finds them through Alembic's chain of revisions, and a case of its own checks that a file named after a random ID is found. The README adds `--rev-id`, for the numbering. |
| Removing a column's default, `alter_column(..., server_default=None)`, passed the test, though the previous release's inserts leave `status`, `attempt_count`, `attempt_base` and `next_attempt_at` to their defaults, so every one would fail. | Flagged. |
| Raw `CREATE UNIQUE INDEX` passed, where `create_index(..., unique=True)` did not. | Raw SQL that creates is flagged, like raw SQL that alters, drops or renames. |
| A failing integration test printed the production database password. The local `.env` held Neon's connection string, which DEPLOYMENT.md says to keep out of it, and the settings' repr showed `DATABASE_URL` in full. No test connects to it: each uses `webhooks_test`. | The repr leaves `DATABASE_URL` out. DEPLOYMENT.md says why `.env` must not hold it: every local command, `alembic upgrade head` included, would run against production. |
| The smoke test sent `Authorization: Bearer `, an invalid header, to a receiver without a token, and a retry that took every transport error for a passing one would have tried it until the wait was over: experiment 1, first try. | The header is sent only with a token, and a request that cannot be sent stops the script at once. |
| Render's proxy can answer `502` while a service restarts, but the producer instructions retried only on `503`. | Producers, and the outbox relay of milestone 6, retry on any `5xx`. |

**What was built.**

- `deploy/smoke_test.py`: one function sends every request, and asks again until the wait is over
  on `502`, `503` and `504`, on a refused or dropped connection and on a timeout; on any other
  answer or error, it stops at once and says why. The readiness check, the submission, reading
  the delivery and asking the receiver all go through it.
- `tests/unit/test_migrations.py`: migrations found through Alembic's chain of revisions; the
  functions of the same file that `upgrade()` calls, directly or not, read with it; removing a
  column's default flagged, and raw SQL that creates.
- The settings' repr leaves `DATABASE_URL` out.
- Documents: the reviews named as AI reviews, by Perplexity, in the README and here; the commit
  messages of 4.1 and 5.3.1 still say "external review", as published. Producers retry on any
  `5xx`. The migration test described as a lint, with what a proof would take.
- 8 more tests, 204 in all. 121 mutations, 7 of them new, all caught.

**Decided against.**

- **Running the previous release's tests against each migrated schema in CI,** the proof the
  review describes. It would catch what experiment 3 shows, but needs the previous release's code
  next to the new migrations, and fails for reasons other than compatibility, as three tests did
  there. No migration is expected during milestone 6, so it would check nothing yet.
- **Following imports and variables in the migration test.** A function from another module, or
  SQL kept in a variable, stays unseen. Each would make a page of rules harder to read, for a
  case the statement and review already cover.
- **Rewriting the commit messages.** They are published, tagged, and in Render's deploy history.
- **A screen recording now.** After milestone 6, one can show a real booking becoming a webhook,
  which says more than the demo's scenes.

**Experiments.**

1. **Restart the API while the smoke test follows a delivery.** Start the receiver and the API,
   but no worker, and run the smoke test. Once it has submitted, stop the API for 7 seconds, then
   the database for 8, then start a worker:

   ```text
   19:39:44 Submitted delivery 94c74f8a-f892-4828-b2dc-94e80f4e9f96.
   19:39:46 Reading the delivery failed (ConnectError: [Errno 111] Connection refused); trying again.
   19:39:51 Reading the delivery failed (ConnectError: [Errno 111] Connection refused); trying again.
   19:39:56 Reading the delivery failed (503 {"detail":"Storage is unavailable or too busy. Retry later."}); trying again.
   19:40:01 Reading the delivery failed (503 {"detail":"Storage is unavailable or too busy. Retry later."}); trying again.
   19:40:06 Delivered after 1 attempt(s), 27s after starting.
   19:40:06 The receiver has it, received 1 time(s).
   ```

   The 5.4.1 version stopped at the first failure: `httpx2.ConnectError: [Errno 111] Connection
   refused`, with a traceback. *Why may the smoke test ask again after these failures, and why
   does it still stop at once on a `401` or a `404`?*

   Because asking again does no harm, and these failures pass. Reading a delivery changes
   nothing, so it can be repeated any number of times; a submission repeats its
   `Idempotency-Key`, so a repeat after a lost answer finds the stored delivery instead of making
   a second one, as in milestone 4. A `502`, `503` or `504`, a refused or dropped connection and a
   timeout all say "not now": the service is restarting, waking up, or waiting for its database,
   and the next try may work. A `401` says the key is wrong, a `404` that the address or the
   delivery is; the next try sends the same request and gets the same answer, so asking again
   would only hide the mistake behind five minutes of waiting. The first try of this experiment
   found a third kind: a request that cannot even be sent, here a header with an empty token,
   fails the same way every time, so it stops the script too. The same split holds for every
   producer, and for CarRental's outbox relay in milestone 6: retry `5xx` and network failures
   with the same key, and alert someone on a `4xx`.

2. **Make a migration as the README said.** Run
   `uv run alembic revision -m "stop storing the event type"`, make its `upgrade()` drop
   `event_type`, and run `uv run pytest tests/unit/test_migrations.py`. In 5.4.1:

   ```text
   25 passed in 0.02s
   ```

   The file was `9657bd605113_stop_storing_the_event_type.py`, and the test looked only for
   `NNNN_*.py`. Now:

   ```text
   7954a4d59bf5_stop_storing_the_event_type.py would break the previous release, which keeps running during a deploy:
     line 19: drop_column drops a column
   ```

   Delete the file afterwards. *Why is a check that cannot find its input worse than no check at
   all?*

   Because it fails open, and silently. Without the check, everyone knows a migration needs a
   careful review by hand. With it, CI was green, and green reads as "checked": a migration that
   would have broken the running instance during a deploy would have passed with the check's
   approval. A test over a list with nothing new in it looks exactly like a test that passed;
   nothing counts what it skipped. Two changes close the gap. The test finds migrations the way
   Alembic runs them, through the chain of revisions, so the set it checks is the set that will
   run. And a case of its own makes a migration file named after a random ID and checks that it
   is found, so choosing the files is tested like the rules. Test what a check reads, not only
   how it judges.

3. **Pass the check, and break the previous release anyway.** Add `0006`, whose `upgrade()`
   gives `next_attempt_at` a default an hour ahead:

   ```python
   op.alter_column(
       "deliveries", "next_attempt_at", server_default=sa.text("now() + interval '1 hour'")
   )
   ```

   The migration test passes it. Then run `uv run pytest tests/integration`. The tests migrate
   their database to the newest revision, so the code of the release before 0006 runs against
   0006's schema: 31 of the 85 fail. With an empty 0006, 3 fail, because they expect the code's
   schema revision to be the newest, which a real 0006 would move along. The other 28 fail
   because of the default, in claims, retries, replays, purges and metrics:

   ```text
   >       assert process_one(db, receiver, SETTINGS) is True
   E       AssertionError: assert False is True
   ```

   Afterwards, downgrade the test database with
   `DATABASE_URL=postgresql://webhooks:webhooks@localhost:5433/webhooks_test uv run alembic downgrade 0005`,
   then delete the file. *What is the difference between "the migration looks additive" and "the
   previous release demonstrably still works", and what would it take to prove the second in
   CI?*

   The first is about shape, the second about behavior. The migration test reads a migration's
   code and knows which operations change the schema's shape in ways the previous release's
   statements cannot survive: a missing column, a new constraint, a removed default. A new default
   value breaks no statement. Every insert of the previous release still succeeds; its deliveries
   only become due an hour later, and its worker finds nothing to claim. Only running the
   previous release shows that. In CI, the proof would be a job that takes the previous release's
   code and tests (`git checkout <previous tag> -- src tests`), keeps the new migrations, and runs
   those tests on a database migrated to the new head: what this experiment did by hand, because
   the code in the working tree is the release before 0006. It costs a second test run per push,
   and a way to tell failures about compatibility from the others, such as the three here. The
   lint stays as the cheap first line: instant, and its message names the operation and the fix.

**Lesson.** A check is only as good as what it finds to check. The review read the migration
test's rules; the gap was in how it chose its files, and it took making a migration the
documented way to see it. Running things for real found the rest too, as the first deployment
had: a password printed by a failing test, a header that could never be sent. Now milestone 6.

## Milestone 6: CarRental, the first producer

**Goal.** Make CarRental's backend the first real producer: every booking change becomes a
webhook, without a booking ever waiting for this service, and without losing or inventing an
event.

**Why.** Milestones 1 to 5 built a service for producers like CarRental, and none used it. Every
guarantee here starts at `202`: before that, the event is the producer's to keep. The user manual
recommended a transactional outbox for that half; this milestone builds one, in TypeScript and
PostgreSQL, in [CarRental#1](https://github.com/DucAnhLe1992/CarRental/pull/1). The service itself
does not change: no code, no migration.

**What was built,** in CarRental:

- `outbox_events` (migration 0008): an event id (a random UUID), its type, the booking, the
  payload, attempts, the next attempt, the time it was sent, the delivery's id and the last error,
  with a partial index on the unsent events that are due.
- `bookingEvents.ts`: `recordBookingEvent`, called inside every transaction that changes a
  booking's status or dates, after the statement that locks or changes the booking's row:
  `booking.created`, `booking.confirmed`, `booking.cancelled` with a reason and the refund's status,
  and `booking.rescheduled` with the previous dates. The payload is the booking as that transaction
  leaves it, with its car, and no names or emails.
- `outboxRelay.ts` and `outboxRules.ts`: a relay in the web service's process, since Render's free
  plan has no background workers. Every 2 seconds it claims up to 10 due events in one statement
  (`FOR UPDATE SKIP LOCKED`, then a 120-second lease), and sends each outside any transaction, with
  the event's id as the `Idempotency-Key`. A `202` marks it sent. A `5xx`, `408`, `429`, a refused
  connection or no answer within 90 seconds is retried after 10 seconds, doubling up to an hour,
  and ends the pass, so the other events wait instead of failing one by one; so does a refused key
  or address. A refused event is logged as needing attention, and the others go on. No event is
  ever dropped.
- `server.ts`: the relay starts when `WEBHOOK_SERVICE_URL` and `WEBHOOK_SERVICE_API_KEY` are set,
  sending the key over `https` only, except to the same machine, and following no redirect. The
  server refuses to start without `outbox_events`, so a deploy whose migration did not run fails,
  and the previous version keeps serving.
- 30 tests: 7 unit tests for the relay's rules; 12 integration tests for the events, among them a
  trigger that breaks the outbox, so that a booking is not made, a cancellation does not happen,
  and Stripe's payment webhook gets a `500` and is sent again; 11 for the relay against a fake
  delivery service. They pass on embedded PostgreSQL locally and on PostgreSQL 16 in CI.

**Found while building.**

| Finding | What changed |
|---|---|
| The relay's tests passed against a fake delivery service that answered a repeated `Idempotency-Key` with `200`. The real one answers `202` with `Idempotent-Replayed: true`, so the relay took every replay for a new delivery. Only experiment 2, run against the real service, showed it. | The relay reads the header, and the fake answers as the real service does. |
| When the payment page could not be created, CarRental cancelled the booking with a single `UPDATE`, outside any transaction. An outbox needs every change to run in a transaction the event can join. | It runs in a transaction, with its event. |
| Several transitions can run without changing anything: Stripe sending an event again, a checkout session expiring after the booking moved to a new one, a second cancel, a reschedule to the same dates, a payment for a booking already cancelled. An event for each would report changes that never happened. | Each records its event only when its `UPDATE` changed a row, or the status really changed. |
| The time an event happened, its transaction's start, is not in commit order: a transaction that waited for a booking's lock started before the one it waited for committed. | Events carry `sequence`, the outbox id, drawn after the lock. Receivers order by it, not by `occurredAt`. |
| `fetch` refuses some ports outright, such as 1, with "bad port": a test meant to show a refused connection showed something else. | The test uses a port that was just freed. |

**Decided against.**

- **Calling the service from the request.** See experiment 1.
- **Holding a transaction open while sending,** with `FOR UPDATE` until the answer. A request can
  take 90 seconds while a free service wakes, holding a pooled connection and the row's lock all
  that time. The lease protects the event as well, with no transaction.
- **`LISTEN`/`NOTIFY` to wake the relay at once.** It needs a connection kept for the session,
  which Neon's pooled endpoint, PgBouncer in transaction mode, does not keep. Polling every 2
  seconds keeps CarRental's database awake while the backend is, up to 15 minutes after the last
  request: at the smallest size, about 0.06 compute-hours per visit, of the free plan's 100 a month.
- **Keeping a booking's events in order in the relay.** The service may still reorder them on a
  retry, and an event that keeps failing would hold back its booking's later ones forever. See
  experiment 3.
- **Giving up on an event,** after some attempts, or once the service's 7-day idempotency window
  has passed. A lost event is worse than a late one, and a resend after the window still carries
  the same `eventId`.
- **Purging sent events.** About 1 KB per booking change; a purge can come with traffic.
- **Refund events,** `booking.refund_succeeded` and `booking.refund_failed`. Three more places
  change a refund's status, for the same pattern; left out to keep the milestone short.

**Experiments.** Each runs CarRental's app, with Stripe's API mocked, against the delivery
service, a worker and the test receiver, all real and local; the worker retries after about 5
seconds instead of 10.

1. **Book while the service is down.** Start the receiver and a worker, but not the API. Start the
   relay with a 4-second base delay, book a car, wait 9 seconds, then start the API:

   ```text
   21:40:56 Booking 1 answered 201 in 47 ms; the delivery service is down.
   21:40:57   [Outbox] Could not send booking.created for booking 1 (event 32f55c90-…, attempt 1): fetch failed: connect ECONNREFUSED 127.0.0.1:8107. Trying again in 4 s.
   21:41:01   [Outbox] Could not send booking.created for booking 1 (event 32f55c90-…, attempt 2): fetch failed: connect ECONNREFUSED 127.0.0.1:8107. Trying again in 8 s.
   21:41:06 The delivery service is up again.
   21:41:09   [Outbox] Sent booking.created for booking 1 (event 32f55c90-…, attempt 3) as delivery 43b65e56-2358-4c2d-8f50-063f3b765551.
   21:41:10 The receiver got booking.created from carrental-exp182157, sequence 1, 1 time(s), as 43b65e56-2358-4c2d-8f50-063f3b765551.
   ```

   *Why does a booking not wait for the delivery service, and why is calling it right after the
   commit not enough?*

   Because the booking is the business, and the event only reports it. Waiting would make
   bookings only as available as both services together: on the free plan, the delivery service
   sleeps and takes about a minute to wake, so a booking would take a minute, and an outage of the
   service that reports bookings would stop bookings. Calling right after the commit avoids the
   wait, but not the loss. The commit and the call are two writes to two systems, a dual write,
   and nothing makes them happen together: a crash, a deploy or an outage between them loses the
   event for good, and a call before the commit can report a booking that then rolls back. The
   outbox makes the event part of the commit, one write that happens or does not, and leaves the
   sending to a job that can be repeated for as long as it takes. The price is the delay, here
   12.7 seconds while the service was down, and delivery at least once rather than exactly once.

2. **Lose the answer.** With everything up, book a car, and let the relay send its event with a
   `fetch` that makes the request and then fails, as when the connection drops after the service
   stored the event, but before its answer arrives. Then run the relay again:

   ```text
   21:41:11   [Outbox] Could not send booking.created for booking 1 (event 9245c266-…, attempt 1): fetch failed: other side closed. Trying again in 10 s.
   21:41:11 The delivery service has 1 delivery for this Idempotency-Key: 27cbd507-74cb-49c4-81a8-bf430d4d4f9f, pending.
   21:41:11   [Outbox] Sent booking.created for booking 1 (event 9245c266-…, attempt 2) as delivery 27cbd507-74cb-49c4-81a8-bf430d4d4f9f, which the service already had.
   21:41:15 Deliveries for the key: 1. The receiver got it 1 time(s), as 27cbd507-74cb-49c4-81a8-bf430d4d4f9f.
   ```

   *The relay sent the event twice. Why did the receiver get one webhook, and what made that
   happen?*

   The second request carried the same `Idempotency-Key`, the event's UUID, so the service did not
   store a second delivery: it found the first, and returned it with `Idempotent-Replayed: true`.
   One delivery is one webhook, with one `webhook-id`. Each hop drops repeats by the identifier the
   hop before it keeps stable: the outbox's `event_id` becomes the `Idempotency-Key`, which maps to
   one `delivery_id`, which is the `webhook-id`; see [Three hops, three
   identifiers](#three-hops-three-identifiers). The relay has to resend, because a lost answer
   looks exactly like a lost request; the key makes resending safe. It has two limits. The service
   remembers a key for its idempotency window, 7 days, while the relay never gives up: a resend
   after a longer outage would make a second delivery, with a new `webhook-id`, which a receiver
   can still recognize by `data.eventId`. And the key is a UUID rather than the row's number,
   which restarts if the table is recreated or a backup restored: a reused number within the window
   would be refused with `409`, or taken for a repeat.

3. **Deliver out of order.** Put the receiver in `error` mode, book a car and relay its event. Once
   attempt 1 has failed, put the receiver back in `ok` mode, cancel the booking and relay that:

   ```text
   +1.1 s booking.created (sequence 1): attempt 1 got HTTP 500; the service will retry in about 5 s.
   +1.1 s The receiver works again. The customer cancels.
   +2.0 s the receiver got booking.cancelled, sequence 2
   +6.2 s the receiver got booking.created, sequence 1
   ```

   *The receiver got `booking.cancelled` before `booking.created`. How should it apply them, and why
   do the relay and the service not keep the order?*

   By `sequence`, for each booking: keep the highest seen, and ignore an event with a lower one.
   Each event carries the whole booking as its change left it, so the newest is all a receiver
   needs: after `booking.cancelled`, the late `booking.created` tells it nothing new. Keeping the
   order end to end would block every hop on the slowest event: the relay holding a booking's
   later events while an earlier one fails, the service delivering one event per booking at a time
   and waiting out every retry. One receiver error would delay everything after it, and an event
   that never succeeds would stop its booking for good. A number costs nothing. It must be the
   sequence and not `occurredAt`: the time is when the transaction started, and a transaction that
   waited for the booking's lock can start before the one it waited for commits. The id is drawn
   after the lock, so it follows the commits.

**Lesson.** The outbox turns "do two things at once", which cannot be done across two systems,
into "write one thing, then send it at least once": a problem this service already solves, with
retries and an idempotency key. And a fake holds only what you believe: the relay's tests agreed
with a fake about a status code the real service never sends, and one run against the real
service found it.

## Three hops, three identifiers

An event crosses three hops, and each one can repeat. Each hop has its own identifier that makes
a repeat harmless:

| Hop | Repeats when | Identifier | Who drops the repeat |
|---|---|---|---|
| Producer to service | The producer resends after a lost answer or a `503` | `Idempotency-Key` | The service, with a unique key and `ON CONFLICT DO NOTHING` |
| Worker to database | A frozen worker wakes up and saves a late result | Claim token | The database, because the write is fenced by `WHERE claim_token = :mine` |
| Service to receiver | The service resends after a timeout or a worker crash | `webhook-id` | The receiver, for example with a `processed_webhooks` table |

Every hop delivers at least once, and every repeat is recognized and dropped. Together, as long as
the receiver drops duplicates, each event takes effect once, with no distributed transaction.

Milestone 4.1 found one more place where an answer can be lost: the API's own commit. It needs no
new identifier. The producer's retry passes through the same first hop, so its `Idempotency-Key`
already makes the retry safe.

Milestone 5.1 made the identifiers trustworthy. An `Idempotency-Key` now belongs to its producer,
so another producer cannot collide with it. And `webhook-id` is signed, with the timestamp and the
body, so an attacker can neither invent a new ID to get past the receiver's duplicate check nor
reuse a captured webhook after five minutes.

Milestone 5.3 added how long each identifier must be remembered. The service forgets an
`Idempotency-Key` when it purges the delivery, so retention must outlast producers' retries. A
receiver forgets `webhook-id`s on its own schedule, so it must remember them as long as the service
may resend, replays included. A replay is the service resending on purpose, and it keeps the
`webhook-id`, so the third hop's identifier still works.

## What comes next

Milestone 5 made the service trustworthy, bounded, observable, repairable, and deployed, and
froze its features. Milestone 6 gave it its first producer: CarRental's bookings now arrive as
webhooks. Friendster could follow as a second producer, with the same outbox; a short recording
of a real booking becoming a webhook would show the whole path to someone who cannot try it.

## Revisiting a milestone

Each milestone is tagged. To run an older one without touching your working copy or your data,
check it out in a separate folder and give it its own databases:

```bash
# In the main checkout, with PostgreSQL running:
docker compose exec db createdb -U webhooks webhooks_m3
git worktree add ../webhook-delivery-service-m3 milestone-3

cd ../webhook-delivery-service-m3
export DATABASE_URL=postgresql+psycopg://webhooks:webhooks@localhost:5433/webhooks_m3
export TEST_DATABASE_URL=postgresql+psycopg://webhooks:webhooks@localhost:5433/webhooks_m3_test
uv sync
uv run alembic upgrade head
uv run pytest   # creates and migrates webhooks_m3_test
```

Then follow that milestone's README. Do not run `docker compose up` in the second folder: it would
try to start another PostgreSQL on the same port. Milestone 1 needs no database. To clean up:

```bash
cd ../webhook-delivery-service
git worktree remove ../webhook-delivery-service-m3
docker compose exec db dropdb -U webhooks webhooks_m3
docker compose exec db dropdb -U webhooks webhooks_m3_test
```
