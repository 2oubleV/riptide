"""Basic rate limiting: a sliding window per client address, in memory.

Enough for a single gateway process in front of a demo. It is not a defence against a
distributed flood; that is what the reverse proxy and the provider firewall are for.
"""

from __future__ import annotations

import time
from collections import deque
from collections.abc import Callable


class SlidingWindowLimiter:
    def __init__(
        self,
        limit: int,
        window_s: float = 60.0,
        max_clients: int = 10_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if limit < 1 or window_s <= 0:
            raise ValueError("limit and window must be positive")
        self._limit = limit
        self._window = window_s
        self._max_clients = max_clients
        self._clock = clock
        self._hits: dict[str, deque[float]] = {}

    def check(self, client: str) -> float:
        """Record a request. Returns 0 if allowed, else the seconds to wait before retrying."""
        now = self._clock()
        hits = self._hits.get(client)
        if hits is None:
            if len(self._hits) >= self._max_clients:
                self._evict(now)
            hits = self._hits[client] = deque()
        horizon = now - self._window
        while hits and hits[0] <= horizon:
            hits.popleft()
        if len(hits) >= self._limit:
            return max(hits[0] + self._window - now, 0.001)
        hits.append(now)
        return 0.0

    def _evict(self, now: float) -> None:
        """Bound memory: forget clients with no request in the window, else the oldest ones."""
        horizon = now - self._window
        for client in [c for c, hits in self._hits.items() if not hits or hits[-1] <= horizon]:
            del self._hits[client]
        while len(self._hits) >= self._max_clients:
            del self._hits[next(iter(self._hits))]
