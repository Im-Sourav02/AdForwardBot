"""Per-user callback rate limiter."""

from __future__ import annotations

import time
from collections import deque


class UserRateLimiter:
    """Enforces per-user minimum callback spacing and sliding-window burst limits."""

    def __init__(
        self,
        min_interval: float = 0.4,
        max_burst: int = 6,
        window_seconds: float = 3.0,
    ) -> None:
        self.min_interval = min_interval
        self.max_burst = max_burst
        self.window_seconds = window_seconds
        self._last_seen: dict[int, float] = {}
        self._history: dict[int, deque[float]] = {}

    def allow(self, user_id: int, now: float | None = None) -> bool:
        """Return True if user_id may perform a callback right now, else False."""
        ts = time.monotonic() if now is None else now
        last = self._last_seen.get(user_id)
        if last is not None and (ts - last) < self.min_interval:
            return False

        hist = self._history.setdefault(user_id, deque())
        cutoff = ts - self.window_seconds
        while hist and hist[0] <= cutoff:
            hist.popleft()
        if len(hist) >= self.max_burst:
            return False

        self._last_seen[user_id] = ts
        hist.append(ts)
        return True
