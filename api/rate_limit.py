"""Small in-process request limiter for protecting the public API surface."""

from __future__ import annotations

import os
import threading
import time
from collections import defaultdict, deque
from collections.abc import Awaitable, Callable

from fastapi import Request
from starlette.responses import JSONResponse, Response


class RateLimiter:
    """Fixed-window limiter keyed by client address.

    This protects each API process independently. A shared gateway should still
    enforce a global limit when the API is deployed with multiple replicas.
    """

    def __init__(self) -> None:
        self.limit = int(os.getenv("API_RATE_LIMIT_REQUESTS", "120"))
        self.window_seconds = float(os.getenv("API_RATE_LIMIT_WINDOW_SECONDS", "60"))
        if self.limit < 1 or self.window_seconds <= 0:
            raise ValueError("API rate-limit settings must be positive")
        self._requests: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def check(self, client_id: str, now: float | None = None) -> tuple[bool, int]:
        current = time.monotonic() if now is None else now
        cutoff = current - self.window_seconds
        with self._lock:
            requests = self._requests[client_id]
            while requests and requests[0] <= cutoff:
                requests.popleft()
            if len(requests) >= self.limit:
                retry_after = max(1, int(requests[0] + self.window_seconds - current))
                return False, retry_after
            requests.append(current)
        return True, 0


async def rate_limit_response(
    request: Request,
    call_next: Callable[[Request], Awaitable[Response]],
) -> Response:
    """Apply the configured limiter to API requests except health and scraping."""
    if request.url.path in {"/live", "/health", "/ready", "/metrics"}:
        return await call_next(request)
    client_id = request.client.host if request.client else "unknown"
    allowed, retry_after = request.app.state.rate_limiter.check(client_id)
    if not allowed:
        return JSONResponse(
            status_code=429,
            content={"detail": "rate limit exceeded"},
            headers={"Retry-After": str(retry_after)},
        )
    return await call_next(request)
