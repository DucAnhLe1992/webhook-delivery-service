import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.dialects.postgresql.psycopg import PGDialect_psycopg
from sqlalchemy.exc import IntegrityError, InternalError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session

from webhook_service import admin, schema, signing
from webhook_service.config import Settings
from webhook_service.db import (
    DatabaseLimitsMissing,
    create_db_engine,
    get_session,
    storage_unavailable,
)
from webhook_service.main import app
from webhook_service.worker import main as worker

ROOT = Path(__file__).resolve().parents[2]
EVENT = {"event_type": "booking.confirmed", "data": {"booking_id": 42}}
# The test database is migrated to the newest revision, which is the one the code requires.
CURRENT = schema.REQUIRED_REVISION
OLDER, NEWER = (f"{int(CURRENT) + step:04d}" for step in (-1, 1))


LOCK_PRODUCER = text("SELECT 1 FROM producers WHERE id = :id FOR UPDATE")


def a_producer(db: Engine):
    with db.begin() as connection:
        return connection.scalar(
            text("INSERT INTO producers (id, name) VALUES (gen_random_uuid(), 'p') RETURNING id")
        )


def test_a_statement_that_runs_too_long_is_cancelled(short_limits_engine):
    started = time.monotonic()

    with short_limits_engine.connect() as connection, pytest.raises(OperationalError) as error:
        connection.execute(text("SELECT pg_sleep(30)"))

    assert time.monotonic() - started < 5
    assert "statement timeout" in str(error.value)
    assert storage_unavailable(error.value)


def test_a_wait_for_a_lock_is_cancelled(db, short_limits_engine):
    producer_id = a_producer(db)
    with db.connect() as stuck:
        # A transaction that holds a lock and does not end.
        stuck.execute(LOCK_PRODUCER, {"id": producer_id})
        started = time.monotonic()
        with short_limits_engine.connect() as connection, pytest.raises(OperationalError) as error:
            connection.execute(LOCK_PRODUCER, {"id": producer_id})

    assert time.monotonic() - started < 5
    assert "lock timeout" in str(error.value)
    assert storage_unavailable(error.value)


def test_a_wait_for_a_pooled_connection_is_cut_short(short_limits_engine):
    held = []
    try:
        with pytest.raises(PoolTimeoutError) as error:
            for _ in range(100):  # Far more connections than the pool hands out.
                started = time.monotonic()
                held.append(short_limits_engine.connect())
        waited = time.monotonic() - started
    finally:
        for connection in held:
            connection.close()

    assert waited < 5
    assert storage_unavailable(error.value)


def test_a_transaction_left_idle_is_ended_and_its_locks_released(db, short_limits_engine):
    producer_id = a_producer(db)

    with Session(short_limits_engine) as frozen:
        frozen.execute(LOCK_PRODUCER, {"id": producer_id})
        time.sleep(1)  # A process that freezes in the middle of its transaction.

        # The lock is free again, so PostgreSQL ended the frozen transaction. Otherwise this
        # waits for the lock and fails with a lock timeout.
        with db.connect() as other:
            other.execute(LOCK_PRODUCER, {"id": producer_id})
        with pytest.raises(InternalError) as error:
            frozen.execute(text("SELECT 1"))

    assert "idle-in-transaction timeout" in str(error.value)
    assert storage_unavailable(error.value)


def test_a_bug_is_not_mistaken_for_an_unavailable_database(db):
    with db.connect() as connection, pytest.raises(IntegrityError) as error:
        # A producer without a name breaks a constraint: a bug, which must not look like an outage.
        connection.execute(text("INSERT INTO producers (id) VALUES (gen_random_uuid())"))

    assert not storage_unavailable(error.value)


class PoolWatcher:
    """Wraps the app and counts the pooled connections in use when a response starts."""

    def __init__(self, app, engine: Engine):
        self.app, self.engine, self.in_use = app, engine, []

    async def __call__(self, scope, receive, send):
        async def watching_send(message):
            if message["type"] == "http.response.start":
                self.in_use.append(self.engine.pool.checkedout())
            await send(message)

        await self.app(scope, receive, watching_send)


def test_a_request_holds_no_connection_while_its_response_is_sent(client, db, api_key):
    delivery_id = client.post("/deliveries", json=EVENT).json()["delivery_id"]
    watcher = PoolWatcher(app, db)

    response = TestClient(watcher, headers={"Authorization": f"Bearer {api_key}"}).get(
        f"/deliveries/{delivery_id}"
    )

    assert response.status_code == 200
    # A slow client cannot keep a connection, or a transaction and its locks, while it reads.
    assert watcher.in_use == [0]


@pytest.mark.parametrize(
    ("required", "ready"),
    [(OLDER, True), (CURRENT, True), (NEWER, False)],
    ids=["code-older-than-database", "same", "code-newer-than-database"],
)
def test_the_api_is_ready_unless_its_code_is_newer_than_the_database(
    client, monkeypatch, required, ready
):
    monkeypatch.setattr(schema, "REQUIRED_REVISION", required)

    # Readiness needs no API key: whatever routes traffic calls it.
    response = TestClient(app).get("/ready")

    if ready:
        assert (response.status_code, response.json()) == (200, {"status": "ready"})
    else:
        assert response.status_code == 503
        assert response.json() == {
            "status": "not ready",
            "detail": f"the database schema is at revision {CURRENT}, and this version of the "
            f"service needs {NEWER} or later. Run `uv run alembic upgrade head`.",
        }


def test_a_database_without_tables_is_reported(engine):
    server = create_engine(engine.url.set(database="postgres"))
    try:
        with server.connect() as connection:
            problem = schema.schema_problem(connection)
    finally:
        server.dispose()

    assert problem == "the database has no tables yet. Run `uv run alembic upgrade head`."


def test_the_worker_does_not_start_when_its_code_is_newer_than_the_database(db, monkeypatch):
    settings = Settings(
        _env_file=None, webhook_secrets=[signing.new_secret()], worker_metrics_port=0
    )
    monkeypatch.setattr(schema, "REQUIRED_REVISION", NEWER)
    monkeypatch.setattr(worker, "get_settings", lambda: settings)
    monkeypatch.setattr(worker, "get_engine", lambda: db)
    monkeypatch.setattr(worker.signal, "signal", lambda *args: None)
    monkeypatch.setattr(worker, "run", lambda *args: pytest.fail("the worker started"))

    with pytest.raises(SystemExit, match=f"needs {NEWER} or later"):
        worker.main()


def test_a_migration_waiting_for_a_lock_gives_up_instead_of_holding_up_every_query(engine):
    url = engine.url.set(database=f"{engine.url.database}_migrations_test")
    server = create_engine(engine.url.set(database="postgres"), isolation_level="AUTOCOMMIT")
    with server.connect() as connection:
        connection.execute(text(f'DROP DATABASE IF EXISTS "{url.database}" WITH (FORCE)'))
        connection.execute(text(f'CREATE DATABASE "{url.database}"'))
    config = Config()
    config.set_main_option("script_location", str(ROOT / "alembic"))
    config.attributes["database_url"] = url
    config.attributes["lock_timeout_seconds"] = 0.3
    command.upgrade(config, "0003")
    database = create_engine(url)
    pool = ThreadPoolExecutor(max_workers=1)

    def revision() -> str:
        with database.connect() as connection:
            return connection.scalar(text("SELECT version_num FROM alembic_version"))

    try:
        with database.connect() as reader:
            # A long transaction that has read deliveries, such as a report.
            reader.execute(text("SELECT count(*) FROM deliveries"))
            started = time.monotonic()
            # Migration 0004 alters deliveries, which needs the reader to finish first. While
            # it waits, every other query on deliveries would wait behind it.
            with pytest.raises(OperationalError, match="lock timeout"):
                pool.submit(command.upgrade, config, "head").result(timeout=10)
            assert time.monotonic() - started < 5
        assert revision() == "0003"

        command.upgrade(config, "head")  # Run again once the reader is done.

        assert revision() == CURRENT
    finally:
        pool.shutdown(wait=False)
        database.dispose()
        with server.connect() as connection:
            connection.execute(text(f'DROP DATABASE "{url.database}" WITH (FORCE)'))
        server.dispose()


@pytest.fixture
def new_engine(db: Engine) -> Iterator[Engine]:
    """The emptied test database, through an engine that has not opened a connection yet."""
    engine = create_db_engine(db.url, Settings(_env_file=None))
    yield engine
    engine.dispose()


@pytest.fixture
def pooler_drops_the_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    """New connections lose the limits on the way, as through PgBouncer told to ignore them."""
    connect = PGDialect_psycopg.connect

    def without_options(self: PGDialect_psycopg, *cargs: Any, **cparams: Any) -> Any:
        cparams.pop("options", None)
        return connect(self, *cargs, **cparams)

    monkeypatch.setattr(PGDialect_psycopg, "connect", without_options)


@pytest.fixture
def pooler_refuses_the_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    """New connections are refused as PgBouncer refuses them, and Neon's pooled endpoint."""

    def refuse(self: PGDialect_psycopg, *cargs: Any, **cparams: Any) -> Any:
        raise psycopg.OperationalError(
            'connection failed: connection to server at "127.0.0.1", port 6432 failed: '
            "FATAL:  unsupported startup parameter in options: statement_timeout"
        )

    monkeypatch.setattr(PGDialect_psycopg, "connect", refuse)


def test_a_connection_without_the_limits_is_never_used(new_engine, pooler_drops_the_limits):
    with pytest.raises(DatabaseLimitsMissing) as error:
        new_engine.connect()

    assert str(error.value) == (
        "the database does not apply the time limits the service sets on its sessions "
        "(statement_timeout is 0 ms, not 5000 ms; lock_timeout is 0 ms, not 2000 ms; "
        "idle_in_transaction_session_timeout is 0 ms, not 10000 ms). DATABASE_URL may point to "
        "a connection pooler, such as PgBouncer or Neon's pooled endpoint, which cannot keep "
        "them. Use a direct (unpooled) connection."
    )
    assert storage_unavailable(error.value)


def test_the_check_leaves_a_new_connection_outside_any_transaction(new_engine):
    with new_engine.connect() as connection:
        status = connection.connection.dbapi_connection.info.transaction_status

    # Otherwise its first statements would run in the check's transaction, and switching it to
    # autocommit would fail.
    assert status == psycopg.pq.TransactionStatus.IDLE


def test_a_pooler_that_refuses_the_limits_is_named_as_the_likely_cause(
    new_engine, pooler_refuses_the_limits
):
    with pytest.raises(DatabaseLimitsMissing) as error:
        new_engine.connect()

    assert str(error.value).startswith(
        "the database refused the time limits the service sets on its sessions (unsupported "
        "startup parameter in options: statement_timeout). DATABASE_URL may point to a "
        "connection pooler"
    )


def test_the_api_answers_503_and_is_not_ready_without_the_limits(
    new_engine, api_key, pooler_drops_the_limits
):
    def new_session() -> Iterator[Session]:
        with Session(new_engine) as session:
            yield session

    app.dependency_overrides[get_session] = new_session
    try:
        submitted = TestClient(app, headers={"Authorization": f"Bearer {api_key}"}).post(
            "/deliveries", json=EVENT
        )
        ready = TestClient(app).get("/ready")
    finally:
        app.dependency_overrides.clear()

    assert submitted.status_code == 503
    assert ready.status_code == 503
    # The reason, which "unavailable or too busy" would hide.
    assert ready.json()["detail"].startswith(
        "the database does not apply the time limits the service sets on its sessions"
    )


def test_the_worker_does_not_start_without_the_limits(
    new_engine, monkeypatch, pooler_drops_the_limits
):
    settings = Settings(
        _env_file=None, webhook_secrets=[signing.new_secret()], worker_metrics_port=0
    )
    monkeypatch.setattr(worker, "get_settings", lambda: settings)
    monkeypatch.setattr(worker, "get_engine", lambda: new_engine)
    monkeypatch.setattr(worker.signal, "signal", lambda *args: None)
    monkeypatch.setattr(worker, "run", lambda *args: pytest.fail("the worker started"))
    monkeypatch.setattr(
        worker.DatabaseErrors, "failed", lambda *args: pytest.fail("it waited, as for an outage")
    )

    # It exits, rather than wait as for an outage: only a new DATABASE_URL helps.
    with pytest.raises(SystemExit, match="cannot start: the database does not apply"):
        worker.main()


def test_webhook_admin_says_what_is_wrong_instead_of_showing_a_traceback(
    new_engine, pooler_drops_the_limits, capsys
):
    assert admin.main(["list"], engine=new_engine) == 1
    assert capsys.readouterr().err.startswith(
        "webhook-admin: the database does not apply the time limits"
    )


def test_migrations_do_not_run_without_their_lock_timeout(engine, pooler_drops_the_limits):
    config = Config()
    config.set_main_option("script_location", str(ROOT / "alembic"))
    config.attributes["database_url"] = engine.url
    config.attributes["lock_timeout_seconds"] = 0.3

    with pytest.raises(DatabaseLimitsMissing, match=r"\(lock_timeout is 0 ms, not 300 ms\)"):
        command.upgrade(config, "head")
