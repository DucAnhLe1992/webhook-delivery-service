"""Remove each safeguard in turn, and check that a test notices.

    uv run python dev/mutations.py             # all of them: about ten minutes
    uv run python dev/mutations.py replay      # only those whose milestone or name has "replay"
    uv run python dev/mutations.py --list      # what there is
    uv run python dev/mutations.py --check     # only check that every piece of code is found

Each mutation replaces one exact piece of code with a broken version, runs the tests that must
catch it, and puts the file back. It counts as caught only if those tests fail. A mutation
whose code is no longer found, or whose tests cannot run, is reported as a problem, and so is
one that no test catches. The tests need PostgreSQL, as usual.

These are the checks of milestones 4.1 to 5.4.2, the early ones first done by hand, kept here so
that anyone can run them again.
"""

import argparse
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

SERVICE = "src/webhook_service/services/delivery_service.py"
PRODUCERS = "src/webhook_service/services/producer_service.py"
MAIN = "src/webhook_service/main.py"
WORKER = "src/webhook_service/worker/main.py"
SENDER = "src/webhook_service/sender.py"
SIGNING = "src/webhook_service/signing.py"
CONFIG = "src/webhook_service/config.py"
DB = "src/webhook_service/db.py"
ADMIN = "src/webhook_service/admin.py"
HEALTH = "src/webhook_service/api/health.py"
CONCURRENCY = "src/webhook_service/api/concurrency_limit.py"
SERVER = "src/webhook_service/server.py"
API_AND_WORKER = "src/webhook_service/api_and_worker.py"
RECEIVER = "src/webhook_service/receiver.py"
MIGRATIONS = "alembic/env.py"
SMOKE_TEST = "deploy/smoke_test.py"

WORKER_TESTS = "tests/integration/test_worker.py"
API_TESTS = "tests/integration/test_deliveries_api.py"
PRODUCER_TESTS = "tests/integration/test_producers.py"
OBSERVABILITY_TESTS = "tests/integration/test_observability.py"
OPERATIONS_TESTS = "tests/integration/test_operations.py"
LIMIT_TESTS = "tests/integration/test_bounded_waits.py"
SIGNING_TESTS = "tests/unit/test_signing.py tests/unit/test_signing_interop.py"
SENDER_TESTS = "tests/unit/test_sender.py"
STORAGE_TESTS = "tests/unit/test_storage_unavailable.py"
SETTINGS_TESTS = "tests/unit/test_settings.py"
SERVER_TESTS = "tests/unit/test_server.py"
SUPERVISOR_TESTS = "tests/unit/test_api_and_worker.py"
RECEIVER_TESTS = "tests/unit/test_receiver.py"
CONCURRENCY_TESTS = "tests/unit/test_concurrency_limit.py"
MIGRATION_GATE = "tests/unit/test_migrations.py"
SMOKE_TEST_TESTS = "tests/unit/test_smoke_test.py"


@dataclass(frozen=True)
class Mutation:
    milestone: str
    name: str
    path: str
    changes: tuple[tuple[str, str], ...]  # (exact code, broken code)
    tests: str  # what pytest runs; it must fail

    @property
    def label(self) -> str:
        return f"[{self.milestone}] {self.name}"


def mutation(milestone: str, name: str, path: str, old: str, new: str, tests: str) -> Mutation:
    return Mutation(milestone, name, path, ((old, new),), tests)


MUTATIONS = [
    # Milestones 2 to 4.1: storing, claiming, recording, retrying.
    mutation(
        "4.1",
        "no commit before 202",
        SERVICE,
        "        session.add(delivery)\n        session.commit()\n",
        "        session.add(delivery)\n        session.flush()\n",
        API_TESTS,
    ),
    mutation(
        "4.1",
        "no 503 for an unavailable database",
        MAIN,
        "@app.exception_handler(OperationalError)\n",
        "",
        f"{STORAGE_TESTS} {API_TESTS}",
    ),
    mutation(
        "4.1",
        "no 503 for a full connection pool",
        MAIN,
        "@app.exception_handler(PoolTimeoutError)\n",
        "",
        API_TESTS,
    ),
    mutation(
        "4.1",
        "deliveries claimed before they are due",
        SERVICE,
        "                Delivery.next_attempt_at <= func.now(),\n            )\n",
        "            )\n",
        WORKER_TESTS,
    ),
    mutation(
        "4.1",
        "claims wait for each other instead of skipping",
        SERVICE,
        "            .limit(1)\n            .with_for_update(skip_locked=True)\n",
        "            .limit(1)\n            .with_for_update()\n",
        WORKER_TESTS,
    ),
    mutation(
        "4.1",
        "a result saved without its claim token",
        SERVICE,
        ".where(Delivery.id == delivery_id, Delivery.claim_token == claim_token)",
        ".where(Delivery.id == delivery_id)",
        WORKER_TESTS,
    ),
    mutation(
        "4.1",
        "a result saved without locking the row",
        SERVICE,
        ".where(Delivery.id == delivery_id, Delivery.claim_token == claim_token)\n"
        "        .with_for_update()\n",
        ".where(Delivery.id == delivery_id, Delivery.claim_token == claim_token)\n",
        WORKER_TESTS,
    ),
    mutation(
        "4.1",
        "expired claims never taken over",
        SERVICE,
        "Delivery.status.in_([DeliveryStatus.PENDING, DeliveryStatus.PROCESSING]),\n"
        "                Delivery.next_attempt_at",
        "Delivery.status == DeliveryStatus.PENDING,\n                Delivery.next_attempt_at",
        WORKER_TESTS,
    ),
    mutation(
        "4.1",
        "a repeated key stored twice",
        SERVICE,
        "        .on_conflict_do_nothing(index_elements=[Delivery.producer_id, "
        "Delivery.idempotency_key])\n",
        "",
        API_TESTS,
    ),
    mutation(
        "4.1",
        "a key reused for other content accepted",
        SERVICE,
        "if original.request_fingerprint != fingerprint:",
        "if False:",
        API_TESTS,
    ),
    mutation(
        "4.1",
        "no attempt limit when an expired claim is taken over",
        SERVICE,
        "if delivery.attempt_count - delivery.attempt_base >= max_attempts:",
        "if False:",
        WORKER_TESTS,
    ),
    mutation(
        "4.1",
        "no attempt limit when a result is saved",
        SERVICE,
        "        and delivery.attempt_count - delivery.attempt_base < max_attempts\n",
        "",
        WORKER_TESTS,
    ),
    mutation(
        "4.1",
        "the random variation takes a wait past the maximum",
        "src/webhook_service/retry.py",
        "return timedelta(seconds=min(max_seconds, jittered))",
        "return timedelta(seconds=jittered)",
        "tests/unit/test_retry.py",
    ),
    mutation(
        "4.1",
        "the response body is read",
        SENDER,
        "            status_code = response.status_code\n",
        "            response.read()\n            status_code = response.status_code\n",
        SENDER_TESTS,
    ),
    mutation(
        "4.1",
        "an unexpected error stops the worker",
        WORKER,
        '                metrics.ERRORS.labels("unexpected").inc()\n',
        "                raise\n",
        WORKER_TESTS,
    ),
    # Milestone 5.1: trust.
    mutation(
        "5.1",
        "any API key accepted",
        PRODUCERS,
        ".where(ApiKey.key_hash == hash_api_key(key), ApiKey.revoked_at.is_(None))",
        ".where(ApiKey.revoked_at.is_(None))",
        PRODUCER_TESTS,
    ),
    mutation(
        "5.1",
        "a revoked API key accepted",
        PRODUCERS,
        ".where(ApiKey.key_hash == hash_api_key(key), ApiKey.revoked_at.is_(None))",
        ".where(ApiKey.key_hash == hash_api_key(key))",
        PRODUCER_TESTS,
    ),
    mutation(
        "5.1",
        "API keys stored as they are",
        PRODUCERS,
        "return hashlib.sha256(key.encode()).hexdigest()",
        "return key",
        PRODUCER_TESTS,
    ),
    mutation(
        "5.1",
        "another producer's delivery readable",
        SERVICE,
        ".where(Delivery.id == delivery_id, Delivery.producer_id == producer_id)",
        ".where(Delivery.id == delivery_id)",
        PRODUCER_TESTS,
    ),
    mutation(
        "5.1",
        "a repeated key looked up across producers",
        SERVICE,
        "Delivery.producer_id == producer_id, Delivery.idempotency_key == idempotency_key",
        "Delivery.idempotency_key == idempotency_key",
        PRODUCER_TESTS,
    ),
    mutation(
        "5.1",
        "the timestamp left out of the signature",
        SIGNING,
        'signed_content = f"{webhook_id}.{timestamp}.".encode() + body',
        'signed_content = f"{webhook_id}..".encode() + body',
        SIGNING_TESTS,
    ),
    mutation(
        "5.1",
        "no age check",
        SIGNING,
        "if abs(now - timestamp) > tolerance_seconds:",
        "if False:",
        SIGNING_TESTS,
    ),
    mutation(
        "5.1",
        "only the first signature checked",
        SIGNING,
        "for signature in signatures\n",
        "for signature in signatures[:1]\n",
        SIGNING_TESTS,
    ),
    mutation(
        "5.1",
        "other bytes signed than those sent",
        SENDER,
        "signing.signature_header(signing_keys, webhook_id, timestamp, body)",
        "signing.signature_header(signing_keys, webhook_id, timestamp, "
        "json.dumps(payload).encode())",
        f"{SENDER_TESTS} {SIGNING_TESTS}",
    ),
    mutation(
        "5.1",
        "no signature sent",
        SENDER,
        '        "webhook-signature": signing.signature_header(signing_keys, webhook_id, '
        "timestamp, body),\n",
        "",
        f"{SENDER_TESTS} {SIGNING_TESTS}",
    ),
    mutation(
        "5.1",
        "the producer's name not sent",
        WORKER,
        "producer=producer_name,",
        'producer="unknown",',
        WORKER_TESTS,
    ),
    mutation(
        "5.1",
        "the worker starts without a webhook secret",
        WORKER,
        "    if not settings.webhook_secrets:\n",
        "    if False:\n",
        WORKER_TESTS,
    ),
    mutation(
        "5.1",
        "settings errors repeat the value",
        CONFIG,
        "hide_input_in_errors=True",
        "hide_input_in_errors=False",
        SIGNING_TESTS,
    ),
    mutation(
        "5.1",
        "no body size limit",
        MAIN,
        "app.add_middleware(BodySizeLimit)\n",
        "",
        API_TESTS,
    ),
    mutation(
        "5.1",
        "a chunked body counted one chunk at a time",
        "src/webhook_service/api/body_limit.py",
        'received += len(message.get("body", b""))',
        'received = len(message.get("body", b""))',
        f"{API_TESTS} tests/unit/test_body_limit.py",
    ),
    # Milestone 5.2: bounded waits.
    mutation(
        "5.2",
        "no statement timeout",
        DB,
        '        "statement_timeout": milliseconds(settings.database_statement_timeout_seconds),\n',
        "",
        LIMIT_TESTS,
    ),
    mutation(
        "5.2",
        "no lock timeout",
        DB,
        '        "lock_timeout": milliseconds(settings.database_lock_timeout_seconds),\n',
        "",
        f"{LIMIT_TESTS} {API_TESTS}",
    ),
    mutation(
        "5.2",
        "no idle-in-transaction timeout",
        DB,
        '        "idle_in_transaction_session_timeout": milliseconds(\n'
        "            settings.database_idle_in_transaction_timeout_seconds\n"
        "        ),\n",
        "",
        LIMIT_TESTS,
    ),
    mutation(
        "5.2",
        "no pool timeout",
        DB,
        "        pool_timeout=settings.database_pool_timeout_seconds,\n",
        "",
        f"{LIMIT_TESTS} {API_TESTS}",
    ),
    mutation(
        "5.2",
        "an unreachable database taken for a bug",
        DB,
        "if isinstance(error, OperationalError | PoolTimeoutError | DatabaseLimitsMissing):",
        "if isinstance(error, PoolTimeoutError | DatabaseLimitsMissing):",
        f"{LIMIT_TESTS} {STORAGE_TESTS}",
    ),
    mutation(
        "5.2",
        "a bug taken for an unavailable database",
        DB,
        "return isinstance(error, DBAPIError) and error.connection_invalidated",
        "return isinstance(error, DBAPIError)",
        LIMIT_TESTS,
    ),
    mutation(
        "5.2",
        "the session kept until the response is sent",
        "src/webhook_service/api/dependencies.py",
        'Depends(get_session, scope="function")',
        "Depends(get_session)",
        LIMIT_TESTS,
    ),
    mutation(
        "5.2",
        "readiness without the schema check",
        "src/webhook_service/api/health.py",
        "        problem = schema_problem(session.connection())\n",
        "        session.connection()\n        problem = None\n",
        LIMIT_TESTS,
    ),
    mutation(
        "5.2",
        "readiness fails when storage is down",
        "src/webhook_service/api/health.py",
        "        if not storage_unavailable(error):\n            raise\n"
        '        problem = "the database is unavailable or too busy"\n',
        "        raise\n",
        STORAGE_TESTS,
    ),
    mutation(
        "5.2",
        "only the exact schema revision accepted",
        "src/webhook_service/schema.py",
        "int(revision) < int(REQUIRED_REVISION)",
        "int(revision) != int(REQUIRED_REVISION)",
        LIMIT_TESTS,
    ),
    mutation(
        "5.2",
        "the code requires an older revision than the newest",
        "src/webhook_service/schema.py",
        'REQUIRED_REVISION = "0005"',
        'REQUIRED_REVISION = "0004"',
        "tests/unit/test_database.py",
    ),
    mutation(
        "5.2",
        "the worker starts against an old schema",
        WORKER,
        "        if problem is not None:\n            sys.exit(",
        "        if False:\n            sys.exit(",
        LIMIT_TESTS,
    ),
    mutation(
        "5.2",
        "the worker does not wait for the database at startup",
        WORKER,
        "            database_errors.failed(error)\n"
        "            stop.wait(settings.poll_interval_seconds)\n"
        "            continue\n",
        "            raise\n",
        STORAGE_TESTS,
    ),
    mutation(
        "5.2",
        "database errors logged without their reason",
        WORKER,
        '"database error (%s), trying again every %ss",\n                reason,',
        '"database error (%s), trying again every %ss",\n                "",',
        WORKER_TESTS,
    ),
    mutation(
        "5.2",
        "migrations wait for locks without a limit",
        MIGRATIONS,
        '{"lock_timeout": milliseconds(lock_timeout_seconds)},',
        "{},",
        LIMIT_TESTS,
    ),
    mutation(
        "5.2",
        "a lock timeout no shorter than the statement timeout",
        CONFIG,
        "        if self.database_lock_timeout_seconds >= self.database_statement_timeout_seconds:",
        "        if False:",
        "tests/unit/test_database.py",
    ),
    # Milestone 5.3: observability and operations.
    mutation(
        "5.3",
        "the replay budget ignored when a claim is taken over",
        SERVICE,
        "if delivery.attempt_count - delivery.attempt_base >= max_attempts:",
        "if delivery.attempt_count >= max_attempts:",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "the replay budget ignored when a result is saved",
        SERVICE,
        "and delivery.attempt_count - delivery.attempt_base < max_attempts",
        "and delivery.attempt_count < max_attempts",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "a replay does not start a new budget",
        SERVICE,
        "            attempt_base=Delivery.attempt_count,\n",
        "",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "the retry delay counted from the first attempt, not the replay",
        WORKER,
        "        attempt - delivery.attempt_base,\n",
        "        attempt,\n",
        WORKER_TESTS,
    ),
    Mutation(
        "5.3",
        "a replay takes deliveries that are not failed",
        SERVICE,
        (
            ("    ).where(Delivery.status == DeliveryStatus.FAILED)\n", "    )\n"),
            (
                ".where(Delivery.id == chosen.c.id, Delivery.status == DeliveryStatus.FAILED)",
                ".where(Delivery.id == chosen.c.id)",
            ),
        ),
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3",
        "a replay ignores the failure time",
        SERVICE,
        "        candidates = candidates.where(Delivery.updated_at >= failed_since)\n",
        "        pass\n",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3",
        "a replay ignores the producer",
        SERVICE,
        "        candidates = candidates.where(Delivery.producer_id == producer_id)\n",
        "        pass\n",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3",
        "the purge takes unfinished deliveries",
        SERVICE,
        "        Delivery.status.in_([DeliveryStatus.DELIVERED, DeliveryStatus.FAILED]),\n"
        "        Delivery.updated_at <",
        "        Delivery.updated_at <",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3",
        "the purge measures age from acceptance",
        SERVICE,
        "Delivery.updated_at < func.now() - older_than",
        "Delivery.created_at < func.now() - older_than",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3",
        "the purge stops after one batch",
        SERVICE,
        "        if result.rowcount < batch_size:\n            return deleted",
        "        return deleted",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3",
        "the purge waits for locked rows",
        SERVICE,
        ".limit(batch_size).with_for_update(skip_locked=True)",
        ".limit(batch_size).with_for_update()",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3",
        "every unfinished delivery counted as due",
        SERVICE,
        "            func.count().filter(due),\n",
        "            func.count(),\n",
        OBSERVABILITY_TESTS,
    ),
    mutation(
        "5.3",
        "a caller's request ID used as it is",
        "src/webhook_service/api/observe.py",
        "current = given if USABLE_REQUEST_ID.fullmatch(given) else uuid.uuid4().hex",
        "current = given or uuid.uuid4().hex",
        OBSERVABILITY_TESTS,
    ),
    mutation(
        "5.3",
        "health checks logged at INFO",
        "src/webhook_service/api/observe.py",
        "level = logging.DEBUG  # Probes",
        "level = logging.INFO  # Probes",
        OBSERVABILITY_TESTS,
    ),
    mutation(
        "5.3",
        "metrics served on the API's port",
        MAIN,
        "app.include_router(health.router)\n",
        "app.include_router(health.router)\nfrom prometheus_client import make_asgi_app\n"
        "app.mount('/metrics', make_asgi_app())\n",
        OBSERVABILITY_TESTS,
    ),
    mutation(
        "5.3",
        "requests refused by the body limit not observed",
        MAIN,
        "app.add_middleware(BodySizeLimit)\napp.add_middleware(ConcurrencyLimit)\n"
        "# Added last, so it runs first: it also sees requests that the limits refuse.\n"
        "app.add_middleware(ObserveRequests)\n",
        "app.add_middleware(ObserveRequests)\napp.add_middleware(BodySizeLimit)\n"
        "app.add_middleware(ConcurrencyLimit)\n",
        OBSERVABILITY_TESTS,
    ),
    mutation(
        "5.3",
        "a database error escapes the queue metrics",
        "src/webhook_service/api/metrics.py",
        "            if not storage_unavailable(error):\n                raise\n"
        "            up.add_metric([], 0)",
        "            raise\n            up.add_metric([], 0)",
        OBSERVABILITY_TESTS,
    ),
    mutation(
        "5.3",
        "repeated submissions counted as stored",
        "src/webhook_service/api/deliveries.py",
        'SUBMISSIONS.labels(producer.name, "stored" if created else "repeat").inc()',
        'SUBMISSIONS.labels(producer.name, "stored").inc()',
        OBSERVABILITY_TESTS,
    ),
    mutation(
        "5.3",
        "every database error logged",
        WORKER,
        "elif now - self.reminded >= self.REMIND_AFTER_SECONDS:",
        "else:",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "the end of a database outage not logged",
        WORKER,
        "        if self.since is not None:\n            failing",
        "        if False:\n            failing",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "a claim taken over is not reported",
        SERVICE,
        "        if expired and on_expired_claim:\n            on_expired_claim(expired)\n",
        "",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "a claim that ran out of attempts is not reported",
        SERVICE,
        "                if on_expired_claim:\n                    on_expired_claim(ExpiredClaim("
        "delivery.id, delivery.attempt_count, True))\n",
        "",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "a discarded result not counted",
        WORKER,
        "        metrics.DISCARDED.inc()\n",
        "",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "a discarded result counted as an attempt too",
        WORKER,
        "        metrics.DISCARDED.inc()\n",
        "        metrics.DISCARDED.inc()\n"
        "        metrics.ATTEMPTS.labels(result.outcome, result.error_category or 'none').inc()\n",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "the delivery latency never measured",
        WORKER,
        "        metrics.DELIVERY_LATENCY.observe(",
        "        (lambda _: None)(",
        WORKER_TESTS,
    ),
    mutation(
        "5.3",
        "a time without a zone read as UTC",
        ADMIN,
        "return parsed if parsed.tzinfo else parsed.astimezone()",
        "return parsed if parsed.tzinfo else parsed.replace(tzinfo=__import__('datetime').UTC)",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3",
        "replay succeeds when it skipped a named delivery",
        ADMIN,
        "            file=sys.stderr,\n        )\n        return 1\n    return 0",
        "            file=sys.stderr,\n        )\n    return 0",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3",
        "a taken metrics port stops the process",
        "src/webhook_service/metrics.py",
        "    except OSError as error:",
        "    except ZeroDivisionError as error:",
        "tests/unit/test_metrics_server.py",
    ),
    mutation(
        "5.3",
        "JSON log lines lose their fields",
        "src/webhook_service/logs.py",
        "                entry[name] = value",
        "                pass",
        "tests/unit/test_logs.py",
    ),
    mutation(
        "5.3",
        "counters appear only at their first increment",
        "src/webhook_service/worker/metrics.py",
        "for status in (DeliveryStatus.DELIVERED, DeliveryStatus.FAILED):\n"
        "    FINISHED.labels(status)\n",
        "",
        "tests/unit/test_worker_metrics.py",
    ),
    # Milestone 5.3.1: review fixes.
    mutation(
        "5.3.1",
        "a replay makes every delivery due at once",
        SERVICE,
        "        due = due + chosen.c.place * timedelta(seconds=1 / per_second)\n",
        "        pass\n",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3.1",
        "a replay ignores the order deliveries were accepted in",
        SERVICE,
        "order_by=(Delivery.created_at, Delivery.id)",
        "order_by=Delivery.id",
        OPERATIONS_TESTS,
    ),
    mutation(
        "5.3.1",
        "retention shorter than the idempotency window",
        CONFIG,
        "        if self.retention_days < self.idempotency_window_days:",
        "        if False:",
        "tests/unit/test_settings.py",
    ),
    # Milestone 5.4: deployment.
    mutation(
        "5.4",
        "a connection without the limits is used anyway",
        DB,
        "    if wrong:\n        raise DatabaseLimitsMissing(",
        "    if False:\n        raise DatabaseLimitsMissing(",
        LIMIT_TESTS,
    ),
    mutation(
        "5.4",
        "a pooler that refuses the limits looks like an outage",
        DB,
        "            if refusal is None:\n                raise\n",
        "            raise\n",
        LIMIT_TESTS,
    ),
    mutation(
        "5.4",
        "the check leaves a new connection in a transaction",
        DB,
        "    dbapi_connection.rollback()\n",
        "",
        LIMIT_TESTS,
    ),
    mutation(
        "5.4",
        "a connection refused for lacking the limits is taken for a bug",
        DB,
        "OperationalError | PoolTimeoutError | DatabaseLimitsMissing):",
        "OperationalError | PoolTimeoutError):",
        LIMIT_TESTS,
    ),
    mutation(
        "5.4",
        "the API answers 500 when a connection lacks the limits",
        MAIN,
        "@app.exception_handler(DatabaseLimitsMissing)\n",
        "",
        LIMIT_TESTS,
    ),
    mutation(
        "5.4",
        "readiness hides why the database is refused",
        HEALTH,
        "    except DatabaseLimitsMissing as error:\n        problem = str(error)\n",
        "",
        LIMIT_TESTS,
    ),
    mutation(
        "5.4",
        "the worker waits for a pooler as for an outage",
        WORKER,
        "        except DatabaseLimitsMissing as error:\n"
        '            sys.exit(f"The worker cannot start: {error}")\n',
        "",
        LIMIT_TESTS,
    ),
    Mutation(
        "5.4",
        "migrations do not check that their lock timeout applies",
        MIGRATIONS,
        (
            ("from sqlalchemy import pool\n", "from sqlalchemy import create_engine, pool\n"),
            (
                "    engine = create_limited_engine(\n"
                "        database_url,\n"
                '        {"lock_timeout": milliseconds(lock_timeout_seconds)},\n',
                "    engine = create_engine(\n"
                "        database_url,\n"
                '        connect_args={"options": f"-c lock_timeout='
                '{milliseconds(lock_timeout_seconds)}"},\n',
            ),
        ),
        LIMIT_TESTS,
    ),
    mutation(
        "5.4",
        "webhook-admin shows a traceback for a pooled DATABASE_URL",
        ADMIN,
        "except (producer_service.ProducerError, DatabaseLimitsMissing) as error:",
        "except producer_service.ProducerError as error:",
        LIMIT_TESTS,
    ),
    mutation(
        "5.4",
        "a postgresql:// URL is left to psycopg2",
        CONFIG,
        'scheme in ("postgres", "postgresql")',
        'scheme in ("postgres",)',
        SETTINGS_TESTS,
    ),
    mutation(
        "5.4",
        "the API ignores $PORT",
        SERVER,
        'default=os.environ.get("PORT", "8000"),',
        'default="8000",',
        SERVER_TESTS,
    ),
    mutation(
        "5.4",
        "beside a worker, the API ignores $PORT",
        API_AND_WORKER,
        'default=os.environ.get("PORT", "8000"),',
        'default="8000",',
        SERVER_TESTS,
    ),
    mutation(
        "5.4",
        "the processes are not stopped: not when asked, nor when one exits",
        API_AND_WORKER,
        "            if child.poll() is None:\n                child.terminate()\n",
        "            pass\n",
        SUPERVISOR_TESTS,
    ),
    mutation(
        "5.4",
        "Ctrl+C is passed on as Ctrl+C",
        API_AND_WORKER,
        "                child.terminate()\n",
        "                child.send_signal(signal.SIGINT)\n",
        SUPERVISOR_TESTS,
    ),
    mutation(
        "5.4",
        "Ctrl+C in a terminal reaches the processes twice",
        API_AND_WORKER,
        "subprocess.Popen(command, process_group=0)",
        "subprocess.Popen(command)",
        SUPERVISOR_TESTS,
    ),
    mutation(
        "5.4",
        "a process that exits by itself with 0 is taken for success",
        API_AND_WORKER,
        "        return statuses[exited] or 1\n",
        "        return statuses[exited]\n",
        SUPERVISOR_TESTS,
    ),
    mutation(
        "5.4",
        "Uvicorn's clean stop is taken for a failure",
        API_AND_WORKER,
        "    stopped_cleanly = (0, exit_status(-signal.SIGTERM))\n",
        "    stopped_cleanly = (0,)\n",
        SUPERVISOR_TESTS,
    ),
    mutation(
        "5.4",
        "no limit on requests in progress",
        CONCURRENCY,
        "        if self.in_progress >= get_settings().max_concurrent_requests:\n",
        "        if False:\n",
        CONCURRENCY_TESTS,
    ),
    mutation(
        "5.4",
        "a finished request keeps its place",
        CONCURRENCY,
        "            self.in_progress -= 1\n",
        "            pass\n",
        CONCURRENCY_TESTS,
    ),
    mutation(
        "5.4",
        "health checks are refused when the API is full",
        CONCURRENCY,
        'if scope["type"] != "http" or scope["path"] in EXEMPT:',
        'if scope["type"] != "http":',
        CONCURRENCY_TESTS,
    ),
    mutation(
        "5.4",
        "the API has no limit on requests in progress",
        MAIN,
        "app.add_middleware(ConcurrencyLimit)\n",
        "",
        API_TESTS,
    ),
    mutation(
        "5.4",
        "the receiver's token is not checked",
        RECEIVER,
        "    if token is None:\n        return\n    given",
        "    if True:\n        return\n    given",
        RECEIVER_TESTS,
    ),
    mutation(
        "5.4",
        "the receiver takes every address for this machine",
        RECEIVER,
        "        return ipaddress.ip_address(host).is_loopback\n",
        "        return True\n",
        RECEIVER_TESTS,
    ),
    mutation(
        "5.4",
        "the receiver listens publicly without secrets and a token",
        RECEIVER,
        "    if problem := unsafe_to_listen(args.host, signing_keys, token):\n",
        "    if problem := None:\n",
        RECEIVER_TESTS,
    ),
    mutation(
        "5.4",
        "the receiver keeps every webhook",
        RECEIVER,
        "        del received[next(iter(received))]\n",
        "        pass\n",
        RECEIVER_TESTS,
    ),
    # Milestone 5.4.1: the migration gate. Its rules live in its test file, so the mutations
    # change that file, and its own cases must notice.
    mutation(
        "5.4.1",
        "the migration gate lets a column be dropped",
        MIGRATION_GATE,
        '    "drop_column": "drops a column",\n',
        "",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.1",
        "the migration gate lets a column be renamed",
        MIGRATION_GATE,
        '        if keyword(call, "new_column_name") is not None:\n',
        "        if False:\n",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.1",
        "the migration gate lets a column become NOT NULL",
        MIGRATION_GATE,
        '        if is_constant(keyword(call, "nullable"), False):\n',
        "        if False:\n",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.1",
        "the migration gate lets a required column be added without a default",
        MIGRATION_GATE,
        "    return required and (default is None or is_constant(default, None))\n",
        "    return False\n",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.1",
        "the migration gate lets a unique index be added",
        MIGRATION_GATE,
        'if name == "create_index" and is_constant(keyword(call, "unique"), True):',
        "if False:",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.1",
        "the migration gate does not read raw SQL",
        MIGRATION_GATE,
        "        if any(RAW_DDL.search(text) for text in texts):\n",
        "        if False:\n",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.1",
        "the migration gate reads downgrade() too",
        MIGRATION_GATE,
        '    waiting = ["upgrade"]\n',
        "    waiting = list(functions)\n",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.1",
        "the migration gate takes a blank statement for a reason",
        MIGRATION_GATE,
        "            and value.value.strip()\n",
        "            and value.value\n",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.1",
        "the migration gate misses batch operations",
        MIGRATION_GATE,
        "    if isinstance(function, ast.Attribute):\n        return function.attr\n",
        "    if isinstance(function, ast.Attribute):\n"
        "        return function.attr"
        ' if getattr(function.value, "id", "") in ("op", "sa") else ""\n',
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.1",
        "the smoke test takes an attempt in progress for the end",
        SMOKE_TEST,
        '        if delivery["status"] in FINISHED:\n',
        '        if delivery["status"] != "pending":\n',
        SMOKE_TEST_TESTS,
    ),
    # Milestone 5.4.2: the last review fixes.
    mutation(
        "5.4.2",
        "the migration gate finds migrations by file name",
        MIGRATION_GATE,
        '    scripts = ScriptDirectory(str(directory)).iterate_revisions("heads", first, '
        "inclusive=True)\n"
        "    return sorted(Path(script.path) for script in scripts)\n",
        '    paths = (directory / "versions").glob("[0-9][0-9][0-9][0-9]_*.py")\n'
        "    return sorted(path for path in paths if path.name[:4] >= first)\n",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.2",
        "the migration gate ignores the functions upgrade() calls",
        MIGRATION_GATE,
        "            waiting += [\n"
        "                called(node) for node in ast.walk(functions[name]) "
        "if isinstance(node, ast.Call)\n"
        "            ]\n",
        "            waiting += []\n",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.2",
        "the migration gate lets a column's default be removed",
        MIGRATION_GATE,
        '        if is_constant(keyword(call, "server_default"), None):\n',
        "        if False:\n",
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.2",
        "the migration gate lets raw SQL create",
        MIGRATION_GATE,
        'RAW_DDL = re.compile(r"\\b(create|alter|drop|rename)\\b", re.IGNORECASE)\n',
        'RAW_DDL = re.compile(r"\\b(alter|drop|rename)\\b", re.IGNORECASE)\n',
        MIGRATION_GATE,
    ),
    mutation(
        "5.4.2",
        "the smoke test stops at an answer that means ask again",
        SMOKE_TEST,
        "TRANSIENT = (502, 503, 504)\n",
        "TRANSIENT = ()\n",
        SMOKE_TEST_TESTS,
    ),
    mutation(
        "5.4.2",
        "the smoke test stops when a connection fails",
        SMOKE_TEST,
        "TRANSIENT_ERRORS = (httpx2.TimeoutException, httpx2.NetworkError, "
        "httpx2.RemoteProtocolError)\n",
        "TRANSIENT_ERRORS = (httpx2.TimeoutException,)\n",
        SMOKE_TEST_TESTS,
    ),
    mutation(
        "5.4.2",
        "the settings print the database password",
        CONFIG,
        "        repr=False,\n",
        "        repr=True,\n",
        SETTINGS_TESTS,
    ),
]


def check(chosen: list[Mutation]) -> list[str]:
    """Every piece of code a mutation replaces must occur exactly once in its file."""
    problems = []
    for mutation in chosen:
        text = (ROOT / mutation.path).read_text()
        for old, _ in mutation.changes:
            if (found := text.count(old)) != 1:
                problems.append(f"{mutation.label}: its code is found {found} times")
    return problems


def pytest(tests: str) -> subprocess.CompletedProcess[str]:
    command = [sys.executable, "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider", *tests.split()]
    # No bytecode is saved from a mutated file. Python trusts a saved .pyc while the source has
    # the same size and modification time, counted in whole seconds. A mutation of the same
    # size, caught and undone within one second, would otherwise live on in every later run.
    environment = os.environ | {"PYTHONDONTWRITEBYTECODE": "1"}
    return subprocess.run(
        command, cwd=ROOT, env=environment, capture_output=True, text=True, timeout=600
    )


def first_failure(result: subprocess.CompletedProcess[str]) -> str:
    for line in result.stdout.splitlines():
        if line.startswith("FAILED"):
            return line.removeprefix("FAILED ").split(" - ")[0]
    return ""


def run(mutation: Mutation) -> tuple[str, str]:
    file = ROOT / mutation.path
    original = file.read_text()
    broken = original
    for old, new in mutation.changes:
        broken = broken.replace(old, new)
    try:
        file.write_text(broken)
        result = pytest(mutation.tests)
    except subprocess.TimeoutExpired:
        return "TIMEOUT", "the tests ran for more than ten minutes"
    finally:
        file.write_text(original)
    # pytest exits with 1 when tests failed. Any other code means they could not run.
    if result.returncode == 1:
        return "caught", first_failure(result)
    if result.returncode == 0:
        return "MISSED", "every test passed"
    return "ERROR", f"pytest exited with {result.returncode}: {result.stdout[-300:].strip()}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("words", nargs="*", help="run only mutations whose label has one of these")
    parser.add_argument("--list", action="store_true", help="list the mutations and stop")
    parser.add_argument("--check", action="store_true", help="only check that the code is found")
    args = parser.parse_args()
    chosen = [
        mutation
        for mutation in MUTATIONS
        if not args.words or any(word.lower() in mutation.label.lower() for word in args.words)
    ]
    if args.list:
        for mutation in chosen:
            print(mutation.label)
        print(f"{len(chosen)} mutations")
        return 0
    if problems := check(chosen):
        print("\n".join(problems))
        return 1
    if args.check:
        print(f"The code of all {len(chosen)} mutations is found.")
        return 0

    selections = sorted({test for mutation in chosen for test in mutation.tests.split()})
    print(f"First, the tests pass without any mutation: {' '.join(selections)}")
    baseline = pytest(" ".join(selections))
    if baseline.returncode != 0:
        print(baseline.stdout[-2000:])
        return 1
    started = time.monotonic()
    problems = []
    for number, mutation in enumerate(chosen, start=1):
        outcome, detail = run(mutation)
        print(f"{number:3} {outcome:<7} {mutation.label}  {detail}", flush=True)
        if outcome != "caught":
            problems.append(mutation.label)
    minutes = (time.monotonic() - started) / 60
    caught = len(chosen) - len(problems)
    print(f"\n{caught} of {len(chosen)} mutations caught, in {minutes:.0f} minutes.")
    for label in problems:
        print(f"Not caught: {label}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
