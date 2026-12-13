"""FloodWait, per-destination spacing, and Telegram RPC error handling utilities."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import TypeVar

from pyrogram import errors

from bot.security import redact_secrets

log = logging.getLogger(__name__)

T = TypeVar("T")

_FLOOD_EXCEPTIONS = (
    errors.FloodWait,
    errors.FloodPremiumWait,
    errors.SlowmodeWait,
)


def extract_wait_seconds(exc: BaseException) -> int | None:
    """Extract the wait duration in seconds from a Telegram FloodWait/SlowmodeWait error."""
    if not isinstance(exc, _FLOOD_EXCEPTIONS) and not isinstance(exc, errors.Flood):
        return None
    val = getattr(exc, "value", None)
    if val is None:
        val = getattr(exc, "seconds", None)
    if isinstance(val, (int, float)):
        return max(0, int(val))
    if isinstance(val, str) and val.isdigit():
        return int(val)
    return 5


async def with_flood_wait(
    coro_factory: Callable[[], Awaitable[T]],
    *,
    max_retries: int = 8,
    on_wait: Callable[[int], Awaitable[None]] | None = None,
    method: str | None = None,
    chat_id: int | str | None = None,
    bot_name: str | None = None,
) -> T:
    """Execute an async Telegram API call, sleeping exact FloodWait (+1s) and retrying."""
    attempt = 0
    while True:
        try:
            return await coro_factory()
        except _FLOOD_EXCEPTIONS as exc:
            attempt += 1
            if attempt > max_retries:
                raise
            wait_s = extract_wait_seconds(exc)
            sleep_s = (wait_s if wait_s is not None else 5) + 1
            method_label = method or getattr(coro_factory, "__name__", None) or "rpc_call"
            log.warning(
                "Telegram FloodWait (%ss) on %s (chat=%s, bot=%s); sleeping %ss (attempt %s/%s)",
                wait_s,
                method_label,
                chat_id if chat_id is not None else "-",
                bot_name or "-",
                sleep_s,
                attempt,
                max_retries,
            )
            if on_wait is not None:
                await on_wait(sleep_s)
            await asyncio.sleep(sleep_s)


class DestinationRateLimiter:
    """Enforces a minimum per-destination delay between copy/send RPC calls."""

    def __init__(self, min_interval_seconds: float = 3.0) -> None:
        self.min_interval_seconds = max(0.0, float(min_interval_seconds))
        self._locks: dict[int, asyncio.Lock] = {}
        self._last_call: dict[int, float] = {}

    async def wait(self, chat_id: int) -> None:
        """Sleep if needed so consecutive calls to chat_id are spaced by min_interval_seconds."""
        if self.min_interval_seconds <= 0.0:
            return
        cid = int(chat_id)
        lock = self._locks.setdefault(cid, asyncio.Lock())
        async with lock:
            now = time.monotonic()
            last = self._last_call.get(cid)
            if last is not None:
                remaining = self.min_interval_seconds - (now - last)
                if remaining > 0:
                    await asyncio.sleep(remaining)
            self._last_call[cid] = time.monotonic()


def format_rpc_error(exc: BaseException, max_len: int = 120) -> str:
    """Format an exception cleanly without leaking sensitive tokens or sessions."""
    raw = getattr(exc, "ID", None) or getattr(exc, "MESSAGE", None) or str(exc) or exc.__class__.__name__
    cleaned = redact_secrets(str(raw)).replace("\n", " ").strip()
    if len(cleaned) > max_len:
        return cleaned[: max_len - 3] + "..."
    return cleaned
