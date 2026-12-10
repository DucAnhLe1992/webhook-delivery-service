import importlib.util
from pathlib import Path

import httpx2
import pytest

# deploy/ holds scripts rather than a package, so the smoke test is loaded from its file.
spec = importlib.util.spec_from_file_location(
    "smoke_test", Path(__file__).parents[2] / "deploy" / "smoke_test.py"
)
assert spec is not None and spec.loader is not None
smoke_test = importlib.util.module_from_spec(spec)
spec.loader.exec_module(smoke_test)


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch):
    monkeypatch.setattr(smoke_test.time, "sleep", lambda seconds: None)


def api_answering(*answers):
    """An API that gives these answers in turn. An exception is raised instead, as when the
    connection fails."""
    remaining = iter(answers)

    def answer(request):
        given = next(remaining)
        if isinstance(given, Exception):
            raise given
        return given

    return httpx2.Client(base_url="https://api.example", transport=httpx2.MockTransport(answer))


def delivery(status, attempt_count=0, error=None):
    return httpx2.Response(
        200,
        json={
            "status": status,
            "attempt_count": attempt_count,
            "last_http_status": None,
            "last_error_category": error,
        },
    )


def test_the_smoke_test_waits_while_an_attempt_is_in_progress(capsys):
    # As on Render: a receiver waking up holds attempt 1 until the worker's timeout, then takes
    # attempt 2.
    api = api_answering(
        delivery("pending"),
        delivery("processing", 1),
        delivery("pending", 1, "timeout"),
        delivery("processing", 2, "timeout"),
        delivery("delivered", 2),
    )

    finished = smoke_test.follow(api, "d-1", deadline=float("inf"))

    assert finished["status"] == "delivered"
    # Attempt 1's failure, once; nothing while an attempt is still in progress.
    assert capsys.readouterr().out.count("failed") == 1


def test_the_smoke_test_reads_again_while_the_api_restarts_or_its_database_resumes(capsys):
    api = api_answering(
        httpx2.ConnectError("[Errno 111] Connection refused"),
        httpx2.Response(503, json={"detail": "Storage is unavailable or too busy. Retry later."}),
        delivery("delivered", 1),
    )

    finished = smoke_test.follow(api, "d-1", deadline=float("inf"))

    assert finished["status"] == "delivered"
    assert capsys.readouterr().out.count("trying again") == 2


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        (httpx2.Response(404, json={"detail": "Delivery not found"}), "got 404"),
        # A request that can never be sent, such as one with an empty token in its header.
        (httpx2.LocalProtocolError("Illegal header value b'Bearer '"), "cannot be sent"),
    ],
)
def test_the_smoke_test_stops_at_once_on_a_failure_that_will_not_pass(failure, message):
    with pytest.raises(SystemExit, match=message):
        smoke_test.follow(api_answering(failure), "d-1", deadline=float("inf"))
