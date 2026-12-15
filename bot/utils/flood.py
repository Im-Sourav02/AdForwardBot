"""FloodWait, per-destination spacing, and Telegram RPC error handling utilities."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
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

_SESSION_FATAL_ERRORS = (
    errors.SessionRevoked,
    errors.SessionExpired,
    errors.AuthKeyUnregistered,
    errors.AuthKeyDuplicated,
    errors.UserDeactivated,
    errors.UserDeactivatedBan,
)


@dataclass(frozen=True, slots=True)
class ClassifiedError:
    """Mapped Telegram/Kurigram exception with user-facing guidance and retry semantics."""

    error_id: str
    user_message: str
    is_flood: bool = False
    wait_seconds: int = 0
    is_session_fatal: bool = False
    is_mirror_blocked: bool = False
    is_channel_restricted: bool = False
    is_channel_limit: bool = False
    is_access_lost: bool = False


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


def _format_wait_duration(seconds: int) -> str:
    """Format wait seconds compactly (e.g. 4m, 1h 10m, 45s)."""
    secs = max(0, int(seconds))
    hours, rem = divmod(secs, 3600)
    minutes, rem_s = divmod(rem, 60)
    if hours > 0:
        return f"{hours}h {minutes}m" if minutes else f"{hours}h"
    if minutes > 0:
        return f"{minutes}m"
    return f"{rem_s}s"


def is_session_fatal_error(exc: BaseException) -> bool:
    """Return True if exc indicates a revoked, expired, banned, or unregistered session."""
    if isinstance(exc, _SESSION_FATAL_ERRORS):
        return True
    err_id = str(getattr(exc, "ID", "") or "").upper()
    return err_id in {
        "SESSION_REVOKED",
        "SESSION_EXPIRED",
        "AUTH_KEY_UNREGISTERED",
        "AUTH_KEY_DUPLICATED",
        "USER_DEACTIVATED",
        "USER_DEACTIVATED_BAN",
    }


def classify_telegram_error(exc: BaseException, *, channel_name: str | None = None) -> ClassifiedError:
    """Map Kurigram exceptions/IDs into human-readable account & mirror status errors."""
    err_id = str(getattr(exc, "ID", None) or exc.__class__.__name__)
    err_upper = err_id.upper()
    ch_label = channel_name or "channel"

    if isinstance(exc, _FLOOD_EXCEPTIONS) or isinstance(exc, errors.Flood):
        wait_s = extract_wait_seconds(exc) or 5
        wait_label = _format_wait_duration(wait_s)
        return ClassifiedError(
            error_id=err_id,
            user_message=f"Rate limited for {wait_label}, press Resume after it ends",
            is_flood=True,
            wait_seconds=wait_s,
        )

    if isinstance(exc, errors.UserRestricted) or err_upper == "USER_RESTRICTED":
        return ClassifiedError(
            error_id="USER_RESTRICTED",
            user_message=(
                "Channel creation restricted: Telegram has limited this account from creating "
                "channels. Check @SpamBot, then press Resume later."
            ),
            is_channel_restricted=True,
        )

    if isinstance(exc, (errors.ChannelsTooMuch, errors.UserChannelsTooMuch)) or err_upper in {
        "CHANNELS_TOO_MUCH",
        "USER_CHANNELS_TOO_MUCH",
    }:
        return ClassifiedError(
            error_id=err_id,
            user_message="This account reached its channel limit.",
            is_channel_limit=True,
        )

    if is_session_fatal_error(exc):
        return ClassifiedError(
            error_id=err_id,
            user_message="Session revoked or invalid. Remove and re-add the account.",
            is_session_fatal=True,
        )

    if isinstance(exc, errors.ChatForwardsRestricted) or err_upper == "CHAT_FORWARDS_RESTRICTED":
        return ClassifiedError(
            error_id="CHAT_FORWARDS_RESTRICTED",
            user_message="Mirror blocked: destination has restrict saving content; workers cannot mirror from it.",
            is_mirror_blocked=True,
        )

    if isinstance(exc, (errors.ChatAdminRequired, errors.ChannelPrivate)) or err_upper in {
        "CHAT_ADMIN_REQUIRED",
        "CHANNEL_PRIVATE",
    }:
        return ClassifiedError(
            error_id=err_id,
            user_message=f"Lost access to {ch_label}.",
            is_access_lost=True,
        )

    return ClassifiedError(
        error_id=err_id,
        user_message=f"Unexpected error: {err_id}",
    )


async def pin_message_with_tracking(
    client: object,
    chat_id: int,
    message_id: int,
    *,
    pin_limiter: DestinationRateLimiter,
    on_wait: Callable[[int], Awaitable[None]] | None = None,
    actor_name: str = "-",
) -> tuple[bool, str | None]:
    """Silently pin a copied text message with 3s/chat rate limiting and non-silent error reporting."""
    if on_wait is not None:
        try:
            await on_wait(int(pin_limiter.min_interval_seconds) + 2)
        except Exception:
            pass
    await pin_limiter.wait(chat_id)
    try:
        await with_flood_wait(
            lambda: client.pin_chat_message(  # type: ignore[attr-defined]
                chat_id=chat_id,
                message_id=message_id,
                disable_notification=True,
            ),
            on_wait=on_wait,
            method="pin_chat_message",
            chat_id=chat_id,
            bot_name=actor_name,
        )
        return True, None
    except Exception as exc:
        err_id = str(getattr(exc, "ID", None) or exc.__class__.__name__)
        reason = format_rpc_error(exc)
        if isinstance(exc, errors.ChatAdminRequired) or "CHAT_ADMIN_REQUIRED" in err_id.upper() or "CHAT_ADMIN_REQUIRED" in reason.upper():
            reason = f"{err_id}: Re-run Settings > Config Workers"
        log.warning(
            "Pin failed [%s] on chat=%s msg=%s actor=%s: %s",
            err_id,
            chat_id,
            message_id,
            actor_name,
            reason,
        )
        return False, reason
