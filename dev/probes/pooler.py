"""Point the service's processes at a real PgBouncer, which cannot keep their time limits.

    uv run python dev/probes/pooler.py

It needs Docker, and takes about half a minute. It starts PostgreSQL and PgBouncer, in
transaction mode as Neon's pooled endpoint runs it, in containers. Then it points the worker,
webhook-admin, the migrations and the API at PgBouncer, twice:

1. PgBouncer as it comes. It refuses the limits that the service sends when it connects, as
   Neon's pooled endpoint does.
2. PgBouncer told to ignore them (ignore_startup_parameters = options). It drops them without a
   word, and the database's defaults, no limits at all, apply instead.

Each time, every process must refuse to work, and say why.
"""

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx2
import psycopg

from webhook_service.signing import new_secret

ROOT = Path(__file__).resolve().parents[2]
BIN = Path(sys.executable).parent
POSTGRES = "postgres:18-alpine"
PGBOUNCER = (
    "edoburu/pgbouncer:v1.26.1-p0"
    "@sha256:488422e38cff912895d0d65d8963fcd306e6ac589a724398b6eb8e294e94d624"
)
NAME = f"wds-pooler-probe-{os.getpid()}"
DATABASE = f"{NAME}-db"
POOLER = f"{NAME}-pgbouncer"
MODES = {
    "refuses": ({}, "the database refused the time limits"),
    "drops": (
        {"IGNORE_STARTUP_PARAMETERS": "extra_float_digits,options"},
        "the database does not apply the time limits",
    ),
}


def docker(*args: str, check: bool = True) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    if check and result.returncode != 0:
        raise SystemExit(f"docker {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


def start_database() -> None:
    docker("network", "create", NAME)
    docker(
        "run", "-d", "--name", DATABASE, "--network", NAME,
        "-e", "POSTGRES_USER=probe", "-e", "POSTGRES_PASSWORD=probe", POSTGRES,
    )  # fmt: skip
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        ready = docker("exec", DATABASE, "pg_isready", "-h", "127.0.0.1", check=False)
        if "accepting connections" in ready:
            return
        time.sleep(0.5)
    raise SystemExit("PostgreSQL did not start")


def start_pooler(settings: dict[str, str]) -> str:
    """Start PgBouncer in front of the database. Returns the URL to reach it from here."""
    port = free_port()
    environment = {
        "DATABASE_URL": f"postgres://probe:probe@{DATABASE}:5432/probe",
        "POOL_MODE": "transaction",
        "AUTH_TYPE": "scram-sha-256",
        "LISTEN_PORT": "6432",
        **settings,
    }
    docker(
        "run", "-d", "--name", POOLER, "--network", NAME, "-p", f"127.0.0.1:{port}:6432",
        *(option for name, value in environment.items() for option in ("-e", f"{name}={value}")),
        PGBOUNCER,
    )  # fmt: skip
    url = f"postgresql://probe:probe@127.0.0.1:{port}/probe"
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            # Without the service's limits, PgBouncer lets the connection through.
            with psycopg.connect(url, connect_timeout=2) as connection:
                connection.execute("SELECT 1")
            return url
        except psycopg.OperationalError:
            time.sleep(0.5)
    raise SystemExit("PgBouncer did not start")


def run(environment: dict[str, str], *command: str) -> tuple[int, str]:
    result = subprocess.run(
        [str(BIN / command[0]), *command[1:]],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=60,
    )
    lines = (result.stdout + result.stderr).strip().splitlines()
    return result.returncode, lines[-1] if lines else ""


def readiness(environment: dict[str, str]) -> tuple[int, str]:
    port = free_port()
    command = [str(BIN / "webhook-api"), "--port", str(port)]
    api = subprocess.Popen(command, cwd=ROOT, env=environment, stderr=subprocess.DEVNULL)
    try:
        deadline = time.monotonic() + 30
        while True:
            try:
                ready = httpx2.get(f"http://127.0.0.1:{port}/ready", timeout=10)
                return ready.status_code, ready.json().get("detail", "")
            except httpx2.TransportError:
                if time.monotonic() > deadline:
                    raise SystemExit("The API did not start") from None
                time.sleep(0.2)
    finally:
        api.send_signal(signal.SIGTERM)
        api.wait(timeout=30)


def probe(mode: str, settings: dict[str, str], expected: str) -> bool:
    print(f"\nPgBouncer {mode} the limits:")
    url = start_pooler(settings)
    environment = os.environ | {
        "DATABASE_URL": url,
        "WEBHOOK_SECRETS": new_secret(),
        "API_METRICS_PORT": "0",
        "WORKER_METRICS_PORT": "0",
    }
    try:
        outcomes = {
            "webhook-worker": run(environment, "webhook-worker"),
            "webhook-admin list": run(environment, "webhook-admin", "list"),
            "alembic upgrade head": run(environment, "alembic", "upgrade", "head"),
            "webhook-api, GET /ready": readiness(environment),
        }
    finally:
        docker("rm", "-f", POOLER, check=False)
    passed = True
    for process, (status, said) in outcomes.items():
        refused = status != 0 and expected in said
        passed &= refused
        print(f"  {'refused' if refused else 'NOT REFUSED'}  {process} ({status}): {said}")
    return passed


def main() -> None:
    try:
        start_database()
        results = [probe(mode, *checks) for mode, checks in MODES.items()]
    finally:
        docker("rm", "-f", POOLER, DATABASE, check=False)
        docker("network", "rm", NAME, check=False)
    if not all(results):
        raise SystemExit("\nA process worked through a pooler that cannot keep its limits.")
    print("\nEvery process refused to work through the pooler, and said why.")


if __name__ == "__main__":
    main()
