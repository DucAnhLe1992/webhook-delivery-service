import asyncio

import pytest
from fastapi import HTTPException

from webhook_service.api.body_limit import BodySizeLimit
from webhook_service.config import get_settings


async def read_the_whole_body(scope, receive, send):
    """An app that reads the body to the end before answering, as FastAPI does."""
    while (await receive()).get("more_body", False):
        pass
    await send({"type": "http.response.start", "status": 202, "headers": []})
    await send({"type": "http.response.body", "body": b""})


def post_in_chunks(size: int) -> list[dict]:
    """Send a body of `size` bytes without Content-Length, in 4 KB messages, as a server passes
    on a chunked request. TestClient cannot do this: it hands the app the whole body at once."""
    messages = [
        {"type": "http.request", "body": b"x" * min(4096, size - start), "more_body": True}
        for start in range(0, size, 4096)
    ] + [{"type": "http.request", "body": b"", "more_body": False}]
    sent: list[dict] = []

    async def receive() -> dict:
        return messages.pop(0)

    async def send(message: dict) -> None:
        sent.append(message)

    scope = {"type": "http", "method": "POST", "path": "/deliveries", "headers": []}
    asyncio.run(BodySizeLimit(read_the_whole_body)(scope, receive, send))
    return sent


def test_a_body_in_many_small_chunks_is_held_to_the_limit_as_a_whole():
    limit = get_settings().max_event_bytes

    assert post_in_chunks(limit)[0]["status"] == 202
    # Each chunk is far below the limit; only their total is above it.
    with pytest.raises(HTTPException) as refused:
        post_in_chunks(limit + 1)
    assert refused.value.status_code == 413
