"""Single-queue log channel broadcaster with line merging and small_caps typography."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from pyrogram import Client, enums
from pyrogram.types import LinkPreviewOptions

from bot.config import Config
from bot.db import Database
from bot.security import redact_secrets
from bot.utils.flood import with_flood_wait
from bot.utils.fonts import esc, small_caps

log = logging.getLogger(__name__)

_MAX_MERGED_CHARS = 3500
_MAX_MERGED_LINES = 20


def format_chunk_log_line(
    *,
    bot_name: str,
    source_name: str,
    dest_name: str,
    success_count: int,
    total_count: int,
    failed_count: int,
    error_reason: str | None,
    account_names: list[str],
    dest_id: int | None = None,
    source_id: int | None = None,
    show_source_id: bool = False,
    sender: str | None = None,
    pin_ok: int = 0,
    pin_failed: int = 0,
    pin_error: str | None = None,
) -> str:
    """Build the standardized per-chunk log line with sender, tap-to-copy chat IDs, and pin stats."""
    bot_part = esc(bot_name)
    src_part = esc(source_name)
    if show_source_id and source_id is not None:
        src_part = f"{src_part} <code>{int(source_id)}</code>"
    dest_part = esc(dest_name)
    if dest_id is not None:
        dest_part = f"{dest_part} <code>{int(dest_id)}</code>"

    if failed_count > 0:
        reason = esc(redact_secrets(error_reason or "Unknown error"))
        status_part = f"{success_count}/{total_count} successful, {failed_count} failed ({reason})"
    else:
        status_part = f"{success_count} successful"

    if sender == "userbot":
        if not bot_name.startswith("Userbot "):
            bot_part = f"Userbot {bot_part}"
        return f"{bot_part} - Forwarded from {src_part} - {status_part} in {dest_part}" + (
            f" in {', '.join(esc(a) for a in account_names)} (user accounts)" if account_names else ""
        ) + (
            f" | Pinned {pin_ok}, failed {pin_failed}"
            + (f" ({esc(redact_secrets(pin_error))})" if pin_failed > 0 and pin_error else "")
            if (pin_ok > 0 or pin_failed > 0)
            else ""
        )
    base = f"{bot_part} - Forwarded from {src_part} - {status_part} in {dest_part}"
    if account_names:
        accs = ", ".join(esc(a) for a in account_names)
        base = f"{base} in {accs} (user accounts)"
    if pin_ok > 0 or pin_failed > 0:
        pin_part = f" | Pinned {pin_ok}, failed {pin_failed}"
        if pin_failed > 0 and pin_error:
            pin_part += f" ({esc(redact_secrets(pin_error))})"
        base = f"{base}{pin_part}"
    if sender:
        return f"[Bots] {base}"
    return base


class LogService:
    """Buffers chunk logs into MongoDB and posts them sequentially via a single queue."""

    def __init__(self, config: Config, db: Database, manager_client: Client) -> None:
        self.config = config
        self.db = db
        self.manager_client = manager_client
        self._queue: asyncio.Queue[str] = asyncio.Queue()
        self._overflow_line: str | None = None
        self._task: asyncio.Task[None] | None = None
        self._running = False

    async def start(self) -> None:
        """Start the background log-channel poster task."""
        self._running = True
        self._task = asyncio.create_task(self._consume_loop(), name="log_channel_queue")

    async def stop(self) -> None:
        """Flush remaining log lines (best effort) and stop the background task."""
        self._running = False
        if self._task is not None:
            await self.flush_once()
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def log_chunk(self, job_id: str, chunk_id: Any, line: str) -> None:
        """Persist a log line in MongoDB and enqueue it for posting to LOG_CHANNEL_ID."""
        await self.db.insert_log(job_id, chunk_id, line)
        await self._queue.put(line)

    async def log_audit(self, line: str) -> None:
        """Enqueue an administrative audit line for posting to LOG_CHANNEL_ID."""
        await self._queue.put(line)

    def _collect_batch(self, first_line: str) -> str:
        """Merge queued lines when the queue backs up, keeping under Telegram's 4096-char limit."""
        lines = [first_line]
        total_len = len(first_line)
        while len(lines) < _MAX_MERGED_LINES:
            if self._overflow_line is not None:
                next_line = self._overflow_line
                self._overflow_line = None
            elif not self._queue.empty():
                next_line = self._queue.get_nowait()
            else:
                break

            if total_len + 1 + len(next_line) > _MAX_MERGED_CHARS:
                self._overflow_line = next_line
                break
            lines.append(next_line)
            total_len += 1 + len(next_line)
        return "\n".join(lines)

    async def flush_once(self) -> bool:
        """Drain and post one merged batch if queued lines exist."""
        if self._overflow_line is not None:
            first = self._overflow_line
            self._overflow_line = None
        elif not self._queue.empty():
            first = self._queue.get_nowait()
        else:
            return False
        payload = small_caps(self._collect_batch(first))
        try:
            await with_flood_wait(
                lambda: self.manager_client.send_message(
                    chat_id=self.config.log_channel_id,
                    text=payload,
                    parse_mode=enums.ParseMode.HTML,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                ),
                method="send_message",
                chat_id=self.config.log_channel_id,
                bot_name="manager",
            )
        except Exception as exc:
            log.warning("Failed posting to LOG_CHANNEL_ID: %s", redact_secrets(str(exc)))
        return True

    async def _consume_loop(self) -> None:
        min_spacing = max(3.0, float(self.config.log_flush_interval_seconds))
        while self._running:
            try:
                if self._overflow_line is not None:
                    first = self._overflow_line
                    self._overflow_line = None
                else:
                    first = await self._queue.get()
                payload = small_caps(self._collect_batch(first))
                try:
                    await with_flood_wait(
                        lambda: self.manager_client.send_message(
                            chat_id=self.config.log_channel_id,
                            text=payload,
                            parse_mode=enums.ParseMode.HTML,
                            link_preview_options=LinkPreviewOptions(is_disabled=True),
                        ),
                        method="send_message",
                        chat_id=self.config.log_channel_id,
                        bot_name="manager",
                    )
                except Exception as exc:
                    log.warning("Failed posting to LOG_CHANNEL_ID: %s", redact_secrets(str(exc)))
                await asyncio.sleep(min_spacing)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.exception("Unexpected error in log consumer loop: %s", exc)
                await asyncio.sleep(2.0)
