import asyncio

from webhook_service.api.concurrency_limit import ConcurrencyLimit
from webhook_service.config import get_settings


def test_beyond_the_limit_a_request_gets_503_at_once_while_health_still_answers():
    limit = get_settings().max_concurrent_requests

    async def scenario() -> dict[str, object]:
        release = asyncio.Event()

        async def app(scope, receive, send):
            if scope["path"] != "/health":
                await release.wait()  # A request still in progress.
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        limited = ConcurrencyLimit(app)

        async def request(path: str) -> tuple[int, dict[bytes, bytes]]:
            sent = []

            async def receive():
                return {"type": "http.request", "body": b"", "more_body": False}

            async def send(message):
                sent.append(message)

            scope = {"type": "http", "method": "POST", "path": path, "headers": []}
            await limited(scope, receive, send)
            return sent[0]["status"], dict(sent[0]["headers"])

        in_progress = [asyncio.create_task(request("/deliveries")) for _ in range(limit)]
        while limited.in_progress < limit:
            await asyncio.sleep(0)
        # Bounded, so that a missing limit fails the test instead of hanging it.
        refused = await asyncio.wait_for(request("/deliveries"), timeout=5)
        health = await asyncio.wait_for(request("/health"), timeout=5)
        release.set()
        finished = await asyncio.gather(*in_progress)
        return {
            "refused": refused,
            "health": health[0],
            "finished": [status for status, _ in finished],
            "after": (await request("/deliveries"))[0],
        }

    outcome = asyncio.run(scenario())

    status, headers = outcome["refused"]
    assert (status, headers[b"retry-after"]) == (503, b"5")
    assert outcome["health"] == 200
    assert outcome["finished"] == [200] * limit
    # Places are given back when requests finish.
    assert outcome["after"] == 200
