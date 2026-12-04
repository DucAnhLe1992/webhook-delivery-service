"""The webhooks the worker sends, checked with the official Standard Webhooks Python library.

dev/interop/verify.mjs does the same with the official JavaScript library.
"""

import time

import httpx2
import pytest
from standardwebhooks.webhooks import Webhook, WebhookVerificationError

from webhook_service import sender, signing

PAYLOAD = {
    "type": "booking.confirmed",
    "producer": "carrental",
    "timestamp": "2026-12-04T20:00:00Z",
    "data": {"booking_id": 42, "guest": "Zoë"},
}


def sent_with(secrets: list[str]) -> httpx2.Request:
    """The request send_webhook makes, as the receiver gets it."""
    sent: list[httpx2.Request] = []

    def answer(request: httpx2.Request) -> httpx2.Response:
        sent.append(request)
        return httpx2.Response(200)

    with httpx2.Client(transport=httpx2.MockTransport(answer)) as client:
        sender.send_webhook(
            client,
            "http://receiver.test/webhooks",
            "4c1a7406-f4aa-4267-9eca-0d2827083bd1",
            PAYLOAD,
            signing_keys=[signing.decode_secret(secret) for secret in secrets],
        )
    [request] = sent
    return request


def test_the_official_library_accepts_what_the_worker_sends():
    secret = signing.new_secret()
    request = sent_with([secret])

    assert Webhook(secret).verify(request.content, dict(request.headers)) == PAYLOAD


def test_during_a_secret_rotation_either_secret_verifies():
    old, new = signing.new_secret(), signing.new_secret()
    request = sent_with([old, new])

    for secret in (old, new):
        assert Webhook(secret).verify(request.content, dict(request.headers)) == PAYLOAD


@pytest.mark.parametrize(
    "tamper",
    [
        pytest.param(lambda body, headers: (body.replace(b"42", b"43"), headers), id="body"),
        pytest.param(lambda body, headers: (body, headers | {"webhook-id": "new"}), id="id"),
        pytest.param(
            lambda body, headers: (
                body,
                headers | {"webhook-timestamp": str(int(headers["webhook-timestamp"]) + 1)},
            ),
            id="timestamp",
        ),
    ],
)
def test_the_official_library_refuses_a_changed_webhook(tamper):
    secret = signing.new_secret()
    request = sent_with([secret])
    body, headers = tamper(request.content, dict(request.headers))

    with pytest.raises(WebhookVerificationError):
        Webhook(secret).verify(body, headers)


def test_the_official_library_refuses_another_secret():
    request = sent_with([signing.new_secret()])

    with pytest.raises(WebhookVerificationError):
        Webhook(signing.new_secret()).verify(request.content, dict(request.headers))


def test_the_official_library_refuses_a_webhook_signed_ten_minutes_ago(monkeypatch):
    secret = signing.new_secret()
    signed_at = time.time() - 600
    monkeypatch.setattr(sender.time, "time", lambda: signed_at)
    request = sent_with([secret])
    monkeypatch.undo()

    # Validly signed, but too old: a captured webhook cannot be replayed later.
    with pytest.raises(WebhookVerificationError, match="too old"):
        Webhook(secret).verify(request.content, dict(request.headers))
