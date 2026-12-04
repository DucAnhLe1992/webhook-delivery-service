import re
from collections.abc import Iterator, Mapping
from functools import lru_cache
from typing import Any

import psycopg
from sqlalchemy import URL, Engine, create_engine, event
from sqlalchemy.engine.interfaces import DBAPIConnection, Dialect
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.orm import Session
from sqlalchemy.pool import ConnectionPoolEntry

from webhook_service.config import Settings, get_settings

# If the database host or the network to it dies without closing the connection, a process
# waiting for an answer gets no error at all. The operating system's keepalive probes would
# start only after two hours. With these, a dead connection fails after about 25 seconds:
# probes start after 10 seconds of silence, and the connection is dropped once nothing has
# come back for 25 seconds, also when data that was sent is never acknowledged.
TCP_SETTINGS = {
    "keepalives": 1,
    "keepalives_idle": 10,
    "keepalives_interval": 5,
    "keepalives_count": 3,
    "tcp_user_timeout": 25_000,
}


def milliseconds(seconds: float) -> int:
    # PostgreSQL reads 0 as "no limit", so a small value is never rounded down to 0.
    return max(1, round(seconds * 1000))


class DatabaseLimitsMissing(Exception):
    """PostgreSQL does not apply the time limits that the service sets on its sessions.

    Unlike an outage, waiting does not cure it: the configuration has to change.
    """


# A pooler in transaction mode runs each transaction on whichever server connection is free, so
# it cannot keep settings for one client's session. It refuses them, or, when told to ignore
# them, drops them without a word, and every wait on the database is unbounded again.
POOLER_ADVICE = (
    "DATABASE_URL may point to a connection pooler, such as PgBouncer or Neon's pooled "
    "endpoint, which cannot keep them. Use a direct (unpooled) connection."
)


def session_limits(settings: Settings) -> dict[str, int]:
    """The limits PostgreSQL applies to every session the service opens, in milliseconds."""
    return {
        "statement_timeout": milliseconds(settings.database_statement_timeout_seconds),
        "lock_timeout": milliseconds(settings.database_lock_timeout_seconds),
        "idle_in_transaction_session_timeout": milliseconds(
            settings.database_idle_in_transaction_timeout_seconds
        ),
    }


def create_limited_engine(url: str | URL, limits: Mapping[str, int], **kwargs: Any) -> Engine:
    """An engine that sets the limits, in milliseconds, on every session it opens.

    They are sent with each new connection, so they hold from its first statement. Each new
    connection is then checked, and one without them is never used: see DatabaseLimitsMissing.
    """
    connect_args = kwargs.pop("connect_args", {}) | {
        "options": " ".join(f"-c {name}={value}" for name, value in limits.items())
    }
    engine = create_engine(url, connect_args=connect_args, **kwargs)

    @event.listens_for(engine, "do_connect")
    def connect(
        dialect: Dialect,
        connection_record: ConnectionPoolEntry,
        cargs: tuple[Any, ...],
        cparams: dict[str, Any],
    ) -> DBAPIConnection:
        try:
            return dialect.connect(*cargs, **cparams)
        except psycopg.OperationalError as error:
            refusal = re.search(r"unsupported startup parameter[^.\n]*", str(error))
            if refusal is None:
                raise
            raise DatabaseLimitsMissing(
                "the database refused the time limits the service sets on its sessions "
                f"({refusal.group()}). {POOLER_ADVICE}"
            ) from error

    @event.listens_for(engine, "connect")
    def check(dbapi_connection: DBAPIConnection, connection_record: ConnectionPoolEntry) -> None:
        verify_limits(dbapi_connection, limits)

    return engine


def verify_limits(dbapi_connection: DBAPIConnection, limits: Mapping[str, int]) -> None:
    """Raise DatabaseLimitsMissing unless the connection's session has the limits."""
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute("SELECT name, setting FROM pg_settings WHERE name = ANY(%s)", [list(limits)])
        applied = {name: int(setting) for name, setting in cursor.fetchall()}
    finally:
        cursor.close()
    # The query began a transaction. Ending it keeps the new connection from sitting idle in one.
    dbapi_connection.rollback()
    wrong = [
        f"{name} is {applied.get(name)} ms, not {value} ms"
        for name, value in limits.items()
        if applied.get(name) != value
    ]
    if wrong:
        raise DatabaseLimitsMissing(
            "the database does not apply the time limits the service sets on its sessions "
            f"({'; '.join(wrong)}). {POOLER_ADVICE}"
        )


def create_db_engine(url: str | URL, settings: Settings) -> Engine:
    """An engine whose every wait on the database is bounded, as the settings say."""
    return create_limited_engine(
        url,
        session_limits(settings),
        # Test pooled connections before use, so the API recovers after a database restart.
        pool_pre_ping=True,
        pool_timeout=settings.database_pool_timeout_seconds,
        connect_args={
            "connect_timeout": settings.database_connect_timeout_seconds,
            **TCP_SETTINGS,
        },
    )


@lru_cache
def get_engine() -> Engine:
    settings = get_settings()
    return create_db_engine(str(settings.database_url), settings)


def get_session() -> Iterator[Session]:
    # expire_on_commit=False keeps loaded values readable after commit without another query.
    with Session(get_engine(), expire_on_commit=False) as session:
        yield session


def storage_unavailable(error: BaseException) -> bool:
    """Whether a database error means the database could not serve the request in time.

    That is the case when it could not be reached, a limit ran out (a statement, a lock wait,
    or a wait for a pooled connection), it ended the session, or a new connection lacked the
    limits (DatabaseLimitsMissing), so it was not used. Other errors are bugs.
    """
    if isinstance(error, OperationalError | PoolTimeoutError | DatabaseLimitsMissing):
        return True
    # For example, PostgreSQL ended a session that sat idle in a transaction for too long.
    return isinstance(error, DBAPIError) and error.connection_invalidated


def describe_error(error: BaseException) -> str:
    """The first line of a database error, such as "canceling statement due to lock timeout"."""
    cause = error.orig if isinstance(error, DBAPIError) else error
    lines = str(cause).strip().splitlines()
    return lines[0] if lines else type(cause).__name__
