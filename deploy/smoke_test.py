"""Check a running deployment end to end: submit an event, and wait until it is delivered.

    API_KEY=wds_... RECEIVER_TOKEN=... uv run python deploy/smoke_test.py \\
        --api https://webhook-delivery.onrender.com --receiver https://webhook-receiver.onrender.com

It submits one smoke.test event with the producer's API key and follows the delivery until it
is delivered or failed. Given the test receiver's address and token, it then asks the receiver
whether the webhook really arrived: "delivered" only says that the receiver answered 2xx.

It waits generously, for services that are asleep: a free Render service takes about a minute
to wake up, for the API and again for the receiver. It exits with 0 if the event arrived.
"""

import argparse
import os
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx2

# A sleeping free service holds a request for about a minute while it wakes up.
REQUEST_TIMEOUT_SECONDS = 90
# Answers that mean "ask again later": a service restarting, or briefly without its database, as
# while Neon resumes it. Any other answer stands.
TRANSIENT = (502, 503, 504)
# Failures that pass in the same way: no connection, no answer in time, or a connection dropped
# mid-answer. Other transport errors, such as a bad URL or header, recur on every try.
TRANSIENT_ERRORS = (httpx2.TimeoutException, httpx2.NetworkError, httpx2.RemoteProtocolError)
# A delivery is finished once delivered or failed. While it is processing, a worker is making an
# attempt, which a receiver that is waking up holds until the worker's timeout.
FINISHED = ("delivered", "failed")


def say(message: str) -> None:
    print(f"{datetime.now():%H:%M:%S} {message}", flush=True)


def ask(what: str, send: Callable[[], httpx2.Response], deadline: float) -> httpx2.Response:
    """Send a request until its answer is not transient, or the wait is over.

    Asking again is safe: reading changes nothing, and a submission repeats its Idempotency-Key.
    """
    while True:
        try:
            response = send()
            if response.status_code not in TRANSIENT:
                return response
            problem = f"{response.status_code} {response.text[:200]}"
        except TRANSIENT_ERRORS as error:
            problem = f"{type(error).__name__}: {error}" if str(error) else type(error).__name__
        except httpx2.TransportError as error:
            sys.exit(f"{what} cannot be sent: {type(error).__name__}: {error}")
        if time.monotonic() > deadline:
            sys.exit(f"{what} failed until the wait was over: {problem}")
        say(f"{what} failed ({problem}); trying again.")
        time.sleep(5)


def wait_until_ready(api: httpx2.Client, deadline: float) -> None:
    response = ask("Checking that the API is ready", lambda: api.get("/ready"), deadline)
    if response.status_code != 200:
        sys.exit(f"The API is not ready: {response.status_code} {response.text[:200]}")


def submit(api: httpx2.Client, deadline: float) -> str:
    # With an Idempotency-Key, a request that timed out can be sent again without a duplicate.
    key = f"smoke-{uuid.uuid4()}"
    event = {"event_type": "smoke.test", "data": {"sent_at": datetime.now(UTC).isoformat()}}
    response = ask(
        "Submitting the event",
        lambda: api.post("/deliveries", json=event, headers={"Idempotency-Key": key}),
        deadline,
    )
    if response.status_code not in (200, 202):
        sys.exit(f"Submitting the event got {response.status_code}: {response.text}")
    return str(response.json()["delivery_id"])


def follow(api: httpx2.Client, delivery_id: str, deadline: float) -> dict[str, Any]:
    reported = None
    while True:
        response = ask(
            "Reading the delivery", lambda: api.get(f"/deliveries/{delivery_id}"), deadline
        )
        if response.status_code != 200:
            sys.exit(f"Reading the delivery got {response.status_code}: {response.text[:200]}")
        delivery: dict[str, Any] = response.json()
        if delivery["status"] in FINISHED:
            return delivery
        # Pending again after an attempt: the attempt failed, and the worker tries again later.
        progress = (delivery["attempt_count"], delivery["last_error_category"])
        if delivery["status"] == "pending" and delivery["attempt_count"] and progress != reported:
            reported = progress
            say(
                f"Attempt {delivery['attempt_count']} failed "
                f"({delivery['last_http_status'] or delivery['last_error_category']}); "
                "the worker tries again later. A receiver that was asleep is waking up."
            )
        if time.monotonic() > deadline:
            sys.exit(f"The delivery is still {delivery['status']} after the wait: {delivery}")
        time.sleep(2)


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--api", required=True, help="the API's address")
    parser.add_argument("--receiver", help="the test receiver's address, to check it got it")
    parser.add_argument(
        "--wait", type=float, default=300, help="give up after this many seconds (default: 300)"
    )
    args = parser.parse_args()
    api_key = os.environ.get("API_KEY")
    if not api_key:
        sys.exit("Set API_KEY to a producer's API key (webhook-admin create-producer smoke).")

    started = time.monotonic()
    deadline = started + args.wait
    api = httpx2.Client(
        base_url=args.api,
        headers={"Authorization": f"Bearer {api_key}"},
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    say(f"Waiting until the API at {args.api} is ready.")
    wait_until_ready(api, deadline)
    delivery_id = submit(api, deadline)
    say(f"Submitted delivery {delivery_id}.")
    delivery = follow(api, delivery_id, deadline)
    took = time.monotonic() - started
    if delivery["status"] != "delivered":
        sys.exit(f"The delivery {delivery['status']} after {took:.0f}s: {delivery}")
    say(f"Delivered after {delivery['attempt_count']} attempt(s), {took:.0f}s after starting.")

    if args.receiver:
        # The receiver needs its token only where others can reach it, and an empty one would
        # make an invalid header.
        token = os.environ.get("RECEIVER_TOKEN", "")
        receiver = httpx2.Client(
            base_url=args.receiver,
            headers={"Authorization": f"Bearer {token}"} if token else {},
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        response = ask("Asking the receiver", lambda: receiver.get("/received"), deadline)
        if response.status_code != 200:
            sys.exit(f"Asking the receiver got {response.status_code}: {response.text[:200]}")
        entry = response.json().get(delivery_id)
        if entry is None:
            # The test receiver keeps what it received in memory, so a restart forgets it.
            sys.exit(
                "The receiver does not have the webhook, though the delivery says delivered, "
                "unless the receiver restarted since."
            )
        # More than once when an attempt that timed out still reached the receiver later.
        say(f"The receiver has it, received {entry['count']} time(s).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
