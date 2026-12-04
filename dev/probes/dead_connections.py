"""Measure what happens to a query when the database's network dies, or the database freezes.

    uv run python dev/probes/dead_connections.py

It needs Docker, and takes about two minutes. It starts PostgreSQL and psql clients in
containers on a network of their own, because from the host Docker Desktop's port forwarding
answers TCP on the containers' behalf and hides a cut. The clients use the same libpq TCP
settings as the service, read from src/webhook_service/db.py.

1. The network is cut while a query runs. With the service's settings the query fails after
   about 25 seconds; with libpq's defaults it is still waiting when the probe gives up.
2. The database is paused (frozen) while a query runs. Its kernel still answers keepalive
   probes, so the query waits for the whole pause: a gap the service documents.
"""

import ast
import os
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
IMAGE = "postgres:18-alpine"
NAME = f"wds-probe-{os.getpid()}"
DATABASE = f"{NAME}-db"
GIVE_UP_SECONDS = 60
PAUSE_SECONDS = 35


def service_tcp_settings() -> dict[str, int]:
    """TCP_SETTINGS from the service's db.py, without importing the service."""
    tree = ast.parse((ROOT / "src/webhook_service/db.py").read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "TCP_SETTINGS":
            return ast.literal_eval(node.value)
    raise SystemExit("TCP_SETTINGS not found in src/webhook_service/db.py")


def docker(*args: str, check: bool = True) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    if check and result.returncode != 0:
        raise SystemExit(f"docker {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def start_database() -> None:
    docker("network", "create", NAME)
    docker(
        "run", "-d", "--name", DATABASE, "--network", NAME,
        "-e", "POSTGRES_PASSWORD=probe", "-e", "POSTGRES_USER=probe", IMAGE,
    )  # fmt: skip
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        ready = docker(
            "exec", DATABASE, "pg_isready", "-U", "probe", "-h", "127.0.0.1", check=False
        )
        if "accepting connections" in ready:
            return
        time.sleep(0.5)
    raise SystemExit("PostgreSQL did not start")


def run_query(client: str, settings: dict[str, int], sql: str) -> subprocess.Popen[str]:
    """Run sql with psql in a container of its own, with these libpq TCP settings."""
    options = " ".join(f"{name}={value}" for name, value in settings.items())
    conninfo = f"host={DATABASE} user=probe dbname=probe connect_timeout=5 {options}"
    return subprocess.Popen(
        ["docker", "run", "--rm", "--name", client, "--network", NAME,
         "-e", "PGPASSWORD=probe", IMAGE, "psql", conninfo, "-Atc", sql],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )  # fmt: skip


def on_database(sql: str) -> str:
    return docker("exec", DATABASE, "psql", "-U", "probe", "-Atc", sql, check=False)


def wait_until_running(sql: str, count: int) -> None:
    """Wait until the queries have reached the database, so they are in flight."""
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        running = on_database(f"SELECT count(*) FROM pg_stat_activity WHERE query = '{sql}'")
        if running == str(count):
            return
        time.sleep(0.2)
    raise SystemExit("the queries did not start")


def network_cut(settings: dict[str, int]) -> None:
    print("1. The network to the database is cut while a query runs.")
    sql = "SELECT pg_sleep(300)"
    queries = {
        "the service's settings": run_query(f"{NAME}-service", settings, sql),
        "libpq's defaults": run_query(f"{NAME}-defaults", {}, sql),
    }
    wait_until_running(sql, len(queries))
    docker("network", "disconnect", NAME, DATABASE)
    cut_at = time.monotonic()
    waiting = dict(queries)
    while waiting and time.monotonic() - cut_at < GIVE_UP_SECONDS:
        for label, query in list(waiting.items()):
            if query.poll() is not None:
                output = query.stdout.read().strip().splitlines() if query.stdout else []
                error = output[-1] if output else f"exit code {query.returncode}"
                print(f"   With {label}: failed {time.monotonic() - cut_at:.0f} s after the cut")
                print(f"     ({error})")
                del waiting[label]
        time.sleep(0.2)
    for label, query in waiting.items():
        print(f"   With {label}: still waiting {GIVE_UP_SECONDS} s after the cut")
        query.kill()
    docker("kill", f"{NAME}-defaults", f"{NAME}-service", check=False)
    docker("network", "connect", NAME, DATABASE)
    # The database never heard that its clients went away: end their queries.
    on_database(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = '{sql}'")


def frozen_database(settings: dict[str, int]) -> None:
    print(f"2. The database is frozen for {PAUSE_SECONDS} s while a 5-second query runs.")
    sql = "SELECT pg_sleep(5)"
    query = run_query(f"{NAME}-paused", settings, sql)
    wait_until_running(sql, 1)
    docker("pause", DATABASE)
    paused_at = time.monotonic()
    time.sleep(PAUSE_SECONDS)
    docker("unpause", DATABASE)
    query.wait(timeout=60)
    print(
        f"   With the service's settings: finished {time.monotonic() - paused_at:.0f} s after "
        "the freeze, once the database resumed."
    )
    print("   Its kernel answered the keepalive probes throughout, so nothing looked dead.")


def main() -> None:
    settings = service_tcp_settings()
    print("The service's TCP settings: " + ", ".join(f"{k}={v}" for k, v in settings.items()))
    try:
        start_database()
        network_cut(settings)
        frozen_database(settings)
    finally:
        for container in (DATABASE, f"{NAME}-service", f"{NAME}-defaults", f"{NAME}-paused"):
            docker("rm", "-f", container, check=False)
        docker("network", "rm", NAME, check=False)


if __name__ == "__main__":
    main()
