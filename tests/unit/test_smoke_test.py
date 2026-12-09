import importlib.util
from pathlib import Path

import httpx2

# deploy/ holds scripts rather than a package, so the smoke test is loaded from its file.
spec = importlib.util.spec_from_file_location(
    "smoke_test", Path(__file__).parents[2] / "deploy" / "smoke_test.py"
)
assert spec is not None and spec.loader is not None
smoke_test = importlib.util.module_from_spec(spec)
spec.loader.exec_module(smoke_test)


def delivery(status, attempt_count=0, error=None):
    return {
        "status": status,
        "attempt_count": attempt_count,
        "last_http_status": None,
        "last_error_category": error,
    }


def test_the_smoke_test_waits_while_an_attempt_is_in_progress(monkeypatch, capsys):
    # As on Render: a receiver waking up holds attempt 1 until the worker's timeout, then takes
    # attempt 2.
    states = iter(
        [
            delivery("pending"),
            delivery("processing", 1),
            delivery("pending", 1, "timeout"),
            delivery("processing", 2, "timeout"),
            delivery("delivered", 2),
        ]
    )
    api = httpx2.Client(
        base_url="https://api.example",
        transport=httpx2.MockTransport(lambda request: httpx2.Response(200, json=next(states))),
    )
    monkeypatch.setattr(smoke_test.time, "sleep", lambda seconds: None)

    finished = smoke_test.follow(api, "d-1", deadline=float("inf"))

    assert finished["status"] == "delivered"
    # Attempt 1's failure, once; nothing while an attempt is still in progress.
    assert capsys.readouterr().out.count("failed") == 1
