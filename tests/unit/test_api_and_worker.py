import json
import os
import signal
import sys
import threading
import time
from pathlib import Path

import pytest

from webhook_service.api_and_worker import supervise

SLEEPER = [sys.executable, "-c", "import time; time.sleep(20)"]
# Like the API and the worker: it stops cleanly on SIGTERM, and on Ctrl+C. It writes which
# signal stopped it, and its process group, to the file it is given. Given "reraise", it then
# ends itself with that signal, as Uvicorn does, and otherwise exits with 0, as the worker does.
GRACEFUL = """
import json, os, signal, sys, time
from pathlib import Path

def stop(signum, frame):
    Path(sys.argv[1]).write_text(json.dumps(
        {"signal": signal.Signals(signum).name, "group": os.getpgid(0)}
    ))
    if sys.argv[2:] == ["reraise"]:
        signal.signal(signum, signal.SIG_DFL)
        signal.raise_signal(signum)
    raise SystemExit(0)

signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)
Path(sys.argv[1]).write_text("ready")
time.sleep(20)
"""


def exits(code: int) -> list[str]:
    return [sys.executable, "-c", f"raise SystemExit({code})"]


def test_when_one_exits_the_other_is_stopped_and_the_status_passed_on():
    started = time.monotonic()

    status = supervise({"API": SLEEPER, "worker": exits(3)})

    assert status == 3
    # The API was stopped, not waited for.
    assert time.monotonic() - started < 10


def test_one_that_exits_without_being_asked_is_a_failure_even_with_status_0():
    assert supervise({"API": SLEEPER, "worker": exits(0)}) == 1


@pytest.mark.parametrize("sent", [signal.SIGTERM, signal.SIGINT], ids=["SIGTERM", "Ctrl+C"])
def test_a_request_to_stop_is_passed_on_once_as_sigterm(tmp_path: Path, sent: signal.Signals):
    reports = {name: tmp_path / name for name in ("API", "worker")}

    def stop_when_both_are_ready() -> None:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if all(report.exists() and report.read_text() for report in reports.values()):
                os.kill(os.getpid(), sent)
                return
            time.sleep(0.02)

    threading.Thread(target=stop_when_both_are_ready, daemon=True).start()
    started = time.monotonic()

    status = supervise(
        {
            "API": [sys.executable, "-c", GRACEFUL, str(reports["API"]), "reraise"],
            "worker": [sys.executable, "-c", GRACEFUL, str(reports["worker"])],
        }
    )

    assert status == 0
    assert time.monotonic() - started < 10
    for report in reports.values():
        stopped = json.loads(report.read_text())
        assert stopped["signal"] == "SIGTERM"
        # So that Ctrl+C in a terminal does not reach the children too: Uvicorn would take
        # the second signal as an order to quit at once.
        assert stopped["group"] != os.getpgid(0)
