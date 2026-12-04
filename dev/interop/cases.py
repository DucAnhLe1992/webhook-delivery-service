"""Webhooks as the worker sends them, and altered copies, for verify.mjs to check.

    npm ci --prefix dev/interop
    uv run python dev/interop/cases.py | node dev/interop/verify.mjs

Each case says whether the official library should accept it. tests/unit/test_signing_interop.py
checks the same with the official Python library.
"""

import base64
import json
import time

import httpx2

from webhook_service import sender, signing

PAYLOAD = {
    "type": "booking.confirmed",
    "producer": "carrental",
    "timestamp": "2026-12-04T20:00:00Z",
    "data": {"booking_id": 42, "guest": "Zoë"},
}


def sent(secrets: list[str], *, seconds_ago: float = 0) -> tuple[dict[str, str], bytes]:
    """The headers and body of the request send_webhook makes."""
    requests: list[httpx2.Request] = []

    def answer(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        return httpx2.Response(200)

    real_time = time.time
    time.time = lambda: real_time() - seconds_ago
    try:
        with httpx2.Client(transport=httpx2.MockTransport(answer)) as client:
            sender.send_webhook(
                client,
                "http://receiver.test/webhooks",
                "4c1a7406-f4aa-4267-9eca-0d2827083bd1",
                PAYLOAD,
                signing_keys=[signing.decode_secret(secret) for secret in secrets],
            )
    finally:
        time.time = real_time
    [request] = requests
    return dict(request.headers), request.content


def case(name: str, secret: str, headers: dict[str, str], body: bytes, valid: bool) -> dict:
    return {
        "name": name,
        "secret": secret,
        "headers": headers,
        "body": base64.b64encode(body).decode(),
        "valid": valid,
    }


def main() -> None:
    secret, old, new = (signing.new_secret() for _ in range(3))
    headers, body = sent([secret])
    rotating_headers, rotating_body = sent([old, new])
    old_headers, old_body = sent([secret], seconds_ago=600)
    later = str(int(headers["webhook-timestamp"]) + 1)
    cases = [
        case("as sent", secret, headers, body, True),
        case("during a rotation, with the old secret", old, rotating_headers, rotating_body, True),
        case("during a rotation, with the new secret", new, rotating_headers, rotating_body, True),
        case("body changed", secret, headers, body.replace(b"42", b"43"), False),
        case("webhook-id changed", secret, headers | {"webhook-id": "new"}, body, False),
        case("timestamp changed", secret, headers | {"webhook-timestamp": later}, body, False),
        case("checked with another secret", signing.new_secret(), headers, body, False),
        case("signed ten minutes ago", secret, old_headers, old_body, False),
    ]
    print(json.dumps(cases))


if __name__ == "__main__":
    main()
