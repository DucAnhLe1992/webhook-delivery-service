"""A receiver to try the service with: `uv run webhook-receiver`. It is not part of the service.

uv run webhook-receiver                       answer 200
uv run webhook-receiver --mode slow           process the event, then answer too late
curl -X PUT localhost:9000/mode/error         switch mode without restarting
curl localhost:9000/received                  what arrived, and how many times

It checks every webhook's signature as a real receiver should, with the secrets in
WEBHOOK_SECRETS (from the environment or .env) or the ones given with --secret, and answers
401 to a webhook that fails the check. It keeps what arrived in memory, the latest 1000.

Anywhere but on 127.0.0.1 it needs WEBHOOK_SECRETS, so that only signed webhooks get in, and
RECEIVER_TOKEN (also from the environment or .env), a password for /received and /mode: send it
as Authorization: Bearer <token>.
"""

import argparse
import asyncio
import hmac
import ipaddress
import json
import logging
import os
import sys
from collections.abc import Sequence
from enum import StrEnum
from typing import Any

import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Request, Response, status

from webhook_service import signing
from webhook_service.config import get_settings
from webhook_service.logs import configure_logging

log = logging.getLogger("receiver")
SIGNED_HEADERS = ("webhook-id", "webhook-timestamp", "webhook-signature")
# The most webhooks it keeps. Past that, the oldest is forgotten for each new one.
MAX_KEPT = 1000


class Mode(StrEnum):
    OK = "ok"  # process the event, answer 200
    SLOW = "slow"  # process the event, then wait longer than the sender's timeout
    ERROR = "error"  # answer 500 without processing
    REJECT = "reject"  # answer 400 without processing


def require_token(request: Request) -> None:
    """Refuse a request without the receiver's token, if it has one."""
    token: str | None = request.app.state.token
    if token is None:
        return
    given = request.headers.get("authorization", "")
    if not hmac.compare_digest(given.encode(), f"Bearer {token}".encode()):
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            detail="Send the receiver's token: Authorization: Bearer <RECEIVER_TOKEN>",
            headers={"WWW-Authenticate": "Bearer"},
        )


app = FastAPI(title="Test receiver")
app.state.mode = Mode.OK
app.state.slow_seconds = 10.0
app.state.signing_keys = []
app.state.token = None
app.state.received = {}


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/webhooks")
async def receive_webhook(request: Request) -> Response:
    mode = app.state.mode
    webhook_id = request.headers.get("webhook-id", "<missing>")
    # The raw bytes as they arrived. The signature covers exactly these, so it must be
    # checked before the JSON is parsed.
    body = await request.body()
    if app.state.signing_keys:
        try:
            signing.verify(app.state.signing_keys, request.headers, body)
        except signing.InvalidSignature as error:
            log.info("%s -> 401 (signature check failed: %s)", webhook_id, error)
            return Response(status_code=401)

    if mode is Mode.ERROR:
        log.info("%s -> 500 (mode=error, not processed)", webhook_id)
        return Response(status_code=500)
    if mode is Mode.REJECT:
        log.info("%s -> 400 (mode=reject, not processed)", webhook_id)
        return Response(status_code=400)

    payload = json.loads(body)
    received = app.state.received
    entry = received.setdefault(webhook_id, {"count": 0, "payload": payload})
    if len(received) > MAX_KEPT:
        del received[next(iter(received))]
    entry["count"] += 1
    # The last copy exactly as it arrived, so it can be sent again to try a replay.
    entry["request"] = {
        "headers": {name: request.headers.get(name) for name in SIGNED_HEADERS},
        "body": body.decode(),
    }
    seen = "DUPLICATE" if entry["count"] > 1 else "first time"
    log.info(
        "%s processed (%s) type=%s producer=%s",
        webhook_id,
        seen,
        payload.get("type"),
        payload.get("producer"),
    )

    if mode is Mode.SLOW:
        log.info(
            "%s waiting %.0fs before answering (mode=slow)", webhook_id, app.state.slow_seconds
        )
        await asyncio.sleep(app.state.slow_seconds)
    return Response(status_code=200)


@app.put("/mode/{mode}", dependencies=[Depends(require_token)])
def set_mode(mode: Mode) -> dict[str, str]:
    app.state.mode = mode
    log.info("mode set to %s", mode)
    return {"mode": mode}


@app.get("/received", dependencies=[Depends(require_token)])
def list_received() -> dict[str, Any]:
    received: dict[str, Any] = app.state.received
    return received


def on_this_machine_only(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def unsafe_to_listen(host: str, signing_keys: list[bytes], token: str | None) -> str | None:
    """Why the receiver may not listen on this address, or None if it may."""
    if on_this_machine_only(host):
        return None
    needed = {"WEBHOOK_SECRETS": signing_keys, "RECEIVER_TOKEN": token}
    missing = [name for name, value in needed.items() if not value]
    if not missing:
        return None
    return (
        f"set {' and '.join(missing)} to listen on {host}, where others can reach it. Without "
        "WEBHOOK_SECRETS it accepts webhooks from anyone, and without RECEIVER_TOKEN anyone can "
        "read what it received and change its mode."
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="webhook-receiver",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--mode", type=Mode, choices=list(Mode), default=Mode.OK)
    parser.add_argument("--host", default="127.0.0.1", help="address to listen on")
    parser.add_argument(
        "--port",
        type=int,
        default=os.environ.get("PORT", "9000"),
        help="port to listen on (default: $PORT, or else 9000)",
    )
    parser.add_argument("--slow-seconds", type=float, default=10.0)
    parser.add_argument(
        "--secret",
        action="append",
        help="a whsec_ secret to check signatures with; repeat for several "
        "(default: the secrets in WEBHOOK_SECRETS)",
    )
    args = parser.parse_args(argv)

    settings = get_settings()
    configure_logging("receiver", settings)
    if args.secret:
        signing_keys = [signing.decode_secret(secret) for secret in args.secret]
    else:
        signing_keys = settings.signing_keys
    token = settings.receiver_token.get_secret_value() if settings.receiver_token else None
    if problem := unsafe_to_listen(args.host, signing_keys, token):
        sys.exit(f"webhook-receiver: {problem}")

    app.state.mode = args.mode
    app.state.slow_seconds = args.slow_seconds
    app.state.signing_keys = signing_keys
    app.state.token = token
    if signing_keys:
        log.info("checking signatures with %d secret(s)", len(signing_keys))
    else:
        log.warning("no secret given: accepting webhooks without checking their signatures")
    uvicorn.run(app, host=args.host, port=args.port, log_config=None, access_log=False)


if __name__ == "__main__":
    main()
