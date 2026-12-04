"""The API and a worker as one service: `webhook-api-and-worker`.

For hosts that run one command per service and charge for background workers, such as Render,
whose free plan has web services only. It starts `webhook-api` and `webhook-worker` as child
processes, each the same as when started alone, and passes SIGTERM or Ctrl+C on to both.

When either one stops, it stops the other and exits, so that the host restarts the pair. A worker
that cannot start, for example, then fails the deploy where it can be seen, instead of leaving an
API that accepts events which nobody delivers. Where background workers are available, run the
API and workers separately, so that each can be restarted and scaled on its own.
"""

import argparse
import logging
import os
import signal
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence

from webhook_service.config import get_settings
from webhook_service.logs import configure_logging

log = logging.getLogger("api_and_worker")
# How often it checks whether a child has exited.
POLL_SECONDS = 0.2


def exit_status(returncode: int) -> int:
    """A child's exit status as a shell reports it: 128 + N for one ended by signal N."""
    return 128 - returncode if returncode < 0 else returncode


def supervise(commands: Mapping[str, Sequence[str]]) -> int:
    """Run the commands until one exits or a stop is asked for, then stop the others.

    Returns the exit status for them all. After a requested stop, it is 0 unless a child failed.
    A child that exits by itself makes it that child's status, and 1 if that is 0: neither
    should stop without being asked to.
    """
    children: dict[str, subprocess.Popen[bytes]] = {}
    stop_requested = False

    def request_stop(signum: int, frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True

    # Set before any child starts, so that no request to stop is missed.
    previous = {sig: signal.signal(sig, request_stop) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        for name, command in commands.items():
            if stop_requested:
                break
            # In a process group of its own, so that Ctrl+C in a terminal reaches only this
            # process, which passes it on once.
            children[name] = subprocess.Popen(command, process_group=0)
        log.info(
            "started the %s",
            " and the ".join(f"{name} (pid {child.pid})" for name, child in children.items()),
            extra={"event": "started", "pids": {name: c.pid for name, c in children.items()}},
        )
        while not stop_requested and all(child.poll() is None for child in children.values()):
            time.sleep(POLL_SECONDS)
        # A child that exits while a stop is asked for may have been sent the signal too.
        exited = None
        if not stop_requested:
            exited = next(name for name, child in children.items() if child.poll() is not None)
            status = exit_status(children[exited].returncode or 0)
            log.error(
                "the %s exited with status %d, so the %s is stopped too",
                exited,
                status,
                " and the ".join(name for name in children if name != exited),
                extra={"event": "child_exited", "child": exited, "status": status},
            )
        else:
            log.info("stopping the %s", " and the ".join(children), extra={"event": "stopping"})
        # SIGTERM, also for Ctrl+C: Uvicorn takes a second Ctrl+C as an order to quit at once.
        for child in children.values():
            if child.poll() is None:
                child.terminate()
        for child in children.values():
            child.wait()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)

    statuses = {name: exit_status(child.returncode) for name, child in children.items()}
    log.info("stopped", extra={"event": "stopped", "statuses": statuses})
    if exited is not None:
        return statuses[exited] or 1
    # Once Uvicorn has stopped cleanly, it ends itself with the SIGTERM it was sent.
    stopped_cleanly = (0, exit_status(-signal.SIGTERM))
    return next((status for status in statuses.values() if status not in stopped_cleanly), 0)


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="webhook-api-and-worker",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--host", default="127.0.0.1", help="address the API listens on")
    parser.add_argument(
        "--port",
        type=int,
        default=os.environ.get("PORT", "8000"),
        help="port the API listens on (default: $PORT, or else 8000)",
    )
    args = parser.parse_args(argv)

    configure_logging("api-and-worker", get_settings())
    python = sys.executable
    api = [python, "-m", "webhook_service.server", "--host", args.host, "--port", str(args.port)]
    sys.exit(supervise({"API": api, "worker": [python, "-m", "webhook_service.worker.main"]}))


if __name__ == "__main__":
    main()
