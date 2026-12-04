"""A limit on how many requests the API handles at once."""

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from webhook_service.config import get_settings

# Liveness must answer even when the API is full. A host such as Render restarts a service whose
# health check fails for a minute, and a restart does not cure an overload.
EXEMPT = {"/health"}


class ConcurrencyLimit:
    """Answer 503 at once to a request that comes while MAX_CONCURRENT_REQUESTS are in progress.

    The routes run in a pool of threads, 40 by default. Without a limit, requests beyond them
    would queue in memory for a thread for as long as an overload lasts. A refused request was
    not read at all, so retrying it is always safe.

    It counts requests, not connections. Uvicorn's own limit (--limit-concurrency) counts open
    connections too, idle ones included, which a proxy in front may keep open by the dozen.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app
        self.in_progress = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in EXEMPT:
            await self.app(scope, receive, send)
            return
        # The check and the count happen without an await between them, on the event loop's one
        # thread, so two requests cannot both take the last place.
        if self.in_progress >= get_settings().max_concurrent_requests:
            response = JSONResponse(
                {
                    "detail": "Too many requests are in progress, and this one was not read. "
                    "Retry later."
                },
                status_code=503,
                headers={"Retry-After": "5"},
            )
            await response(scope, receive, send)
            return
        self.in_progress += 1
        try:
            await self.app(scope, receive, send)
        finally:
            self.in_progress -= 1
