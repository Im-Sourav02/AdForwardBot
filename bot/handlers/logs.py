"""Owner-only /logs command reading redacted entries from the rotating log file."""

from __future__ import annotations

import os
import re
from pathlib import Path

from pyrogram import Client, enums, filters
from pyrogram.types import Message

from bot.app import AppContext
from bot.handlers.common import require_admin_message
from bot.security import redact_secrets
from bot.ui.sender import reply_ui
from bot.utils.flood import with_flood_wait
from bot.utils.fonts import esc, small_caps

_MAX_LOG_LINES = 2000
_DEFAULT_LOG_LINES = 100
_LOG_LEVEL_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d+\s+\[([A-Z]+)\]")


def _parse_logs_args(text: str) -> tuple[int, bool] | None:
    """Parse '/logs', '/logs <n>', '/logs errors' (up to 2000 lines). None on invalid args."""
    parts = (text or "").strip().split()[1:]
    limit = _DEFAULT_LOG_LINES
    errors_only = False
    for p in parts:
        low = p.lower()
        if low in ("errors", "error", "warn", "warnings"):
            errors_only = True
        else:
            try:
                val = int(p)
            except ValueError:
                return None
            if val <= 0:
                return None
            limit = min(val, _MAX_LOG_LINES)
    return limit, errors_only


def _read_tail_log_lines(
    log_path: Path,
    *,
    limit: int,
    errors_only: bool,
) -> list[str]:
    """Read up to `limit` tail lines (including wrapped .1 file if current log is shorter), redacted."""
    files_to_read: list[Path] = []
    backup1 = Path(f"{log_path}.1")
    if backup1.exists():
        files_to_read.append(backup1)
    if log_path.exists():
        files_to_read.append(log_path)
    if not files_to_read:
        return []

    raw_lines: list[str] = []
    for p in files_to_read:
        try:
            with open(p, "r", encoding="utf-8", errors="replace") as fh:
                raw_lines.extend(fh.read().splitlines())
        except OSError:
            continue

    if errors_only:
        filtered: list[str] = []
        in_error_entry = False
        for line in raw_lines:
            m = _LOG_LEVEL_RE.match(line)
            if m:
                lvl = m.group(1)
                in_error_entry = lvl in ("WARNING", "ERROR", "CRITICAL")
            if in_error_entry:
                filtered.append(line)
        selected = filtered[-limit:]
    else:
        selected = raw_lines[-limit:]

    return [redact_secrets(line) for line in selected]


def register_log_handlers(app: Client, ctx: AppContext) -> None:
    """Register owner-only /logs command in private chat."""

    @app.on_message(filters.command("logs") & filters.private)
    async def cmd_logs(_client: Client, message: Message) -> None:
        uid = await require_admin_message(ctx, message)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await reply_ui(message, "Only the bot owner can view logs.")
            return

        parsed = _parse_logs_args(getattr(message, "text", "") or "")
        if parsed is None:
            await reply_ui(
                message,
                "Invalid syntax.\nUsage: /logs, /logs 500 (max 2000), or /logs errors",
            )
            return

        limit, errors_only = parsed
        lines = _read_tail_log_lines(
            Path(ctx.config.log_file_path),
            limit=limit,
            errors_only=errors_only,
        )
        if not lines:
            await reply_ui(
                message,
                "No matching log lines found." if errors_only else "Log file is empty.",
            )
            return

        payload = "\n".join(lines)
        label = "Error Logs" if errors_only else "Bot Logs"
        header = small_caps(f"{label} (last {len(lines)} lines):") + "\n"
        pre_msg = f"<pre>{esc(payload)}</pre>"
        full_msg = f"{header}{pre_msg}"

        if len(full_msg) <= 4096:
            await with_flood_wait(
                lambda: message.reply_text(
                    full_msg,
                    parse_mode=enums.ParseMode.HTML,
                    disable_notification=True,
                ),
                method="reply_text",
                chat_id=message.chat.id if message.chat else None,
            )
            return
        if len(pre_msg) <= 4096:
            await with_flood_wait(
                lambda: message.reply_text(
                    pre_msg,
                    parse_mode=enums.ParseMode.HTML,
                    disable_notification=True,
                ),
                method="reply_text",
                chat_id=message.chat.id if message.chat else None,
            )
            return

        # Exceeds 4096 chars -> upload as a UTF-8 .txt document
        tmp_dir = Path(ctx.config.tmp_download_dir)
        tmp_dir.mkdir(parents=True, exist_ok=True)
        out_path = tmp_dir / f"bot_logs_{uid}.txt"
        out_path.write_text(payload + "\n", encoding="utf-8")
        try:
            caption = small_caps(f"{label} (last {len(lines)} lines)")
            await with_flood_wait(
                lambda: message.reply_document(
                    document=str(out_path),
                    caption=caption,
                    parse_mode=enums.ParseMode.HTML,
                ),
                method="reply_document",
                chat_id=message.chat.id if message.chat else None,
            )
        finally:
            try:
                os.remove(out_path)
            except OSError:
                pass
