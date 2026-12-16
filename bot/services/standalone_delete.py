"""Standalone /delete range deletion engine (Change 3)."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any

from pyrogram import Client, enums, errors

from bot.config import Config
from bot.db import Database
from bot.services.clients import UserSessionPool, WorkerPool, resolve_channel_safely
from bot.services.logger import LogService
from bot.ui.sender import edit_ui
from bot.utils.flood import DestinationRateLimiter, format_rpc_error, with_flood_wait
from bot.utils.fonts import esc

log = logging.getLogger(__name__)


def _has_delete_privilege(member: Any) -> bool:
    """Return True if chat member has admin/owner rights including delete messages."""
    status = getattr(member, "status", None)
    if status == enums.ChatMemberStatus.OWNER:
        return True
    if status == enums.ChatMemberStatus.ADMINISTRATOR:
        privs = getattr(member, "privileges", None)
        if privs is not None:
            return bool(getattr(privs, "can_delete_messages", False))
    return False


def _is_ignorable_delete_error(exc: BaseException) -> bool:
    """Ids that do not exist or are already deleted are not failures."""
    ignorable_names = {"MessageIdInvalid", "MessageIdsEmpty", "MessagesEmpty", "MessageDeleteForbidden"}
    if exc.__class__.__name__ in ignorable_names:
        return True
    if isinstance(exc, (errors.MessageIdInvalid, errors.MessageIdsEmpty)):
        return True
    text = str(exc).upper()
    return "MESSAGE_ID_INVALID" in text or "MESSAGE_IDS_EMPTY" in text


@dataclass(slots=True)
class StandaloneDeleteResult:
    """Result summary for one /delete range deletion run."""

    total: int = 0
    deleted: int = 0
    failed: int = 0
    error_reason: str | None = None
    cancelled: bool = False


class StandaloneDeleteService:
    """Executes batched /delete jobs independently of forward queue slots."""

    def __init__(
        self,
        config: Config,
        db: Database,
        manager_client: Client,
        worker_pool: WorkerPool,
        user_sessions: UserSessionPool,
        logger_service: LogService | None = None,
    ) -> None:
        self.config = config
        self.db = db
        self.manager_client = manager_client
        self.worker_pool = worker_pool
        self.user_sessions = user_sessions
        self.logger_service = logger_service
        self._rate_limiter = DestinationRateLimiter(float(config.delete_rate_limit_seconds))
        self._active_by_client: dict[str, str] = {}
        self._cancelled_keys: set[str] = set()
        self._lock = asyncio.Lock()

    @staticmethod
    def client_key(sender: str, account_id: int | None = None) -> str:
        """Canonical key enforcing one running delete per client."""
        if str(sender) == "userbot":
            return f"userbot:{int(account_id)}" if account_id is not None else "userbot"
        return "bots"

    def is_client_busy(self, client_key: str) -> bool:
        """Return True if a standalone delete is currently active for client_key."""
        return client_key in self._active_by_client

    def is_account_busy(self, account_id: int) -> bool:
        """Return True if a delete job currently uses this userbot account."""
        return f"userbot:{int(account_id)}" in self._active_by_client

    def request_cancel(self, client_key: str) -> bool:
        """Mark an active standalone delete run for cancellation after current batch."""
        if client_key not in self._active_by_client:
            return False
        self._cancelled_keys.add(client_key)
        return True

    async def resolve_chat(
        self,
        chat_ref: int | str,
        *,
        sender: str,
        account_id: int | None,
    ) -> tuple[int, str]:
        """Resolve chat_id & title via the selected sender."""
        if str(sender) == "userbot":
            if account_id is None:
                raise ValueError("No userbot account selected.")
            sess = self.user_sessions.get_session(int(account_id))
            if sess is None:
                raise ValueError("Chosen userbot session is offline or logged out.")
            chat = await resolve_channel_safely(sess, chat_ref)
            cid = int(chat.id)
            title = getattr(chat, "title", None) or getattr(chat, "username", None) or str(cid)
            return cid, title

        # For Bots: try manager first, then enabled workers
        try:
            chat = await resolve_channel_safely(self.manager_client, chat_ref)
            cid = int(chat.id)
            title = getattr(chat, "title", None) or getattr(chat, "username", None) or str(cid)
            return cid, title
        except Exception:
            pass

        bots = await self.db.list_bots(enabled_only=True)
        for b in bots:
            wc = self.worker_pool.get_client(int(b["bot_id"]))
            if wc is None:
                continue
            try:
                chat = await resolve_channel_safely(wc, chat_ref)
                cid = int(chat.id)
                title = getattr(chat, "title", None) or getattr(chat, "username", None) or str(cid)
                return cid, title
            except Exception:
                continue

        raise ValueError("Cannot access this chat with any enabled worker bot.")

    async def get_authorized_clients(
        self,
        chat_id: int,
        *,
        sender: str,
        account_id: int | None,
    ) -> list[tuple[Client, str]]:
        """Check delete-messages admin rights strictly on the chosen sender."""
        authorized: list[tuple[Client, str]] = []
        if str(sender) == "userbot":
            if account_id is None:
                return []
            sess = self.user_sessions.get_session(int(account_id))
            if sess is None:
                return []
            label = f"Userbot {account_id}"
            try:
                member = await with_flood_wait(
                    lambda: sess.get_chat_member(chat_id, "me"),
                    method="get_chat_member",
                    chat_id=chat_id,
                    bot_name=label,
                )
                if _has_delete_privilege(member):
                    authorized.append((sess, label))
            except Exception as exc:
                log.debug("Userbot %s delete perm check failed in %s: %s", account_id, chat_id, format_rpc_error(exc))
            return authorized

        bots = await self.db.list_bots(enabled_only=True)
        for b in bots:
            bid = int(b["bot_id"])
            wc = self.worker_pool.get_client(bid)
            if wc is None:
                continue
            label = str(b.get("name") or f"Bot {bid}")
            try:
                member = await with_flood_wait(
                    lambda c=wc: c.get_chat_member(chat_id, "me"),
                    method="get_chat_member",
                    chat_id=chat_id,
                    bot_name=label,
                )
                if _has_delete_privilege(member):
                    authorized.append((wc, label))
            except Exception as exc:
                log.debug("Worker %s delete perm check failed in %s: %s", label, chat_id, format_rpc_error(exc))
                continue
        return authorized

    async def execute_delete_range(
        self,
        *,
        chat_id: int,
        chat_title: str,
        first_id: int,
        last_id: int,
        sender: str,
        account_id: int | None,
        progress_message: Any,
        cancel_markup: Any,
        actor_label: str = "admin",
        sender_label: str = "Bots",
    ) -> StandaloneDeleteResult:
        """Delete message IDs [low..high] in batches of 100 spread across authorized clients."""
        c_key = self.client_key(sender, account_id)
        async with self._lock:
            if c_key in self._active_by_client:
                raise RuntimeError("A delete operation is already running for this sender.")
            self._active_by_client[c_key] = f"{chat_id}:{first_id}-{last_id}"
            self._cancelled_keys.discard(c_key)

        low, high = min(int(first_id), int(last_id)), max(int(first_id), int(last_id))
        all_ids = list(range(low, high + 1))
        result = StandaloneDeleteResult(total=len(all_ids))

        try:
            clients = await self.get_authorized_clients(chat_id, sender=sender, account_id=account_id)
            if not clients:
                result.failed = len(all_ids)
                result.error_reason = "No authorized client with delete rights"
                return result

            batch_size = max(1, min(100, int(self.config.delete_batch_size)))
            edit_interval = float(self.config.progress_edit_interval_seconds)
            last_edit_ts = 0.0
            last_edit_text = ""

            async def _maybe_edit(text: str, *, force: bool = False, markup: Any = cancel_markup) -> None:
                nonlocal last_edit_ts, last_edit_text
                if text == last_edit_text and not force:
                    return
                now = time.monotonic()
                if force or (now - last_edit_ts >= edit_interval):
                    try:
                        await edit_ui(progress_message, text, reply_markup=markup)
                        last_edit_ts = now
                        last_edit_text = text
                    except Exception:
                        pass

            processed = 0
            batches = [all_ids[i : i + batch_size] for i in range(0, len(all_ids), batch_size)]
            for idx, batch in enumerate(batches):
                if c_key in self._cancelled_keys:
                    result.cancelled = True
                    break

                client, c_label = clients[idx % len(clients)]
                # Per-chat limiter for delete calls (batches of up to 100, FloodWait-safe)
                await self._rate_limiter.wait(chat_id)

                if c_key in self._cancelled_keys:
                    result.cancelled = True
                    break

                try:
                    await with_flood_wait(
                        lambda c=client, ids=batch: c.delete_messages(chat_id, ids),
                        method="delete_messages",
                        chat_id=chat_id,
                        bot_name=c_label,
                    )
                    result.deleted += len(batch)
                except Exception as exc:
                    if _is_ignorable_delete_error(exc):
                        result.deleted += len(batch)
                    else:
                        result.failed += len(batch)
                        if not result.error_reason:
                            result.error_reason = format_rpc_error(exc)

                processed += len(batch)
                pct = int((processed / result.total) * 100) if result.total else 100
                await _maybe_edit(
                    f"<b>Deleting Messages</b>\n\n"
                    f"Chat: <b>{esc(chat_title)}</b>\n"
                    f"Progress: <code>{processed} / {result.total}</code> ({pct}%)",
                    force=(processed == result.total),
                )

            if self.logger_service is not None:
                reason_suffix = f" ({esc(result.error_reason)})" if result.error_reason else ""
                status_tag = "cancelled" if result.cancelled else "done"
                await self.logger_service.log_audit(
                    f"/delete [{esc(sender_label)}] in {esc(chat_title)} <code>{chat_id}</code> "
                    f"({low}-{high}, {status_tag}) by {esc(actor_label)}: "
                    f"Deleted {result.deleted} of {result.total}, {result.failed} failed{reason_suffix}"
                )
            return result
        finally:
            async with self._lock:
                self._active_by_client.pop(c_key, None)
                self._cancelled_keys.discard(c_key)
