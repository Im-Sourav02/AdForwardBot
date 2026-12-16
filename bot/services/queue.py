"""Mongo-backed per-account channel creation task queue with pause/resume and Kurigram error handling."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import timedelta
from typing import Any

from pyrogram import Client

from bot.config import Config
from bot.db import Database, utcnow
from bot.services.clients import UserSessionPool
from bot.services.promoter import PromoterService, WORKER_PRIVILEGES
from bot.ui.sender import send_ui
from bot.utils.flood import (
    _format_wait_duration,
    classify_telegram_error,
    format_rpc_error,
    with_flood_wait,
)
from bot.utils.fonts import esc

log = logging.getLogger(__name__)

_FLOOD_MAX_AUTO_WAIT_SECONDS = 600


class ChannelQueueService:
    """Manages per-account clone channel creation + worker promotion asyncio tasks."""

    def __init__(
        self,
        config: Config,
        db: Database,
        user_sessions: UserSessionPool,
        promoter: PromoterService,
        *,
        manager_client: Client | None = None,
        logger_service: Any | None = None,
        backup_service: Any | None = None,
    ) -> None:
        self.config = config
        self.db = db
        self.user_sessions = user_sessions
        self.promoter = promoter
        self.manager_client = manager_client
        self.logger_service = logger_service
        self.backup_service = backup_service
        self.clone_sync: Any = None

        self._account_tasks: dict[int, asyncio.Task[None]] = {}
        self._account_wake: dict[int, asyncio.Event] = {}
        self._pause_requested: set[int] = set()
        self._running = False
        self._process_lock = asyncio.Lock()
        self._last_create_ts: dict[int, float] = {}

    def attach_runtime(
        self,
        *,
        manager_client: Client | None = None,
        logger_service: Any | None = None,
        backup_service: Any | None = None,
        clone_sync: Any | None = None,
    ) -> None:
        """Attach runtime services lazily when constructed before AppContext finishes."""
        if manager_client is not None:
            self.manager_client = manager_client
        if logger_service is not None:
            self.logger_service = logger_service
        if backup_service is not None:
            self.backup_service = backup_service
        if clone_sync is not None:
            self.clone_sync = clone_sync

    def list_account_tasks(self) -> dict[int, asyncio.Task[None]]:
        """Return active per-account asyncio tasks registered in the task registry."""
        return {
            aid: task
            for aid, task in self._account_tasks.items()
            if not task.done()
        }

    def get_runtime_task(self, account_id: int) -> asyncio.Task[None] | None:
        """Return the active creation asyncio.Task for account_id, or None."""
        task = self._account_tasks.get(int(account_id))
        if task is not None and not task.done():
            return task
        return None

    async def start(self) -> None:
        """Reset interrupted 'creating' entries and start tasks for unpaused accounts with pending items."""
        await self.db.reset_stuck_channel_creations()
        self._running = True
        accounts = await self.db.list_accounts()
        for acc in accounts:
            aid = int(acc["user_id"])
            if acc.get("paused"):
                continue
            pending = await self.db.channel_queue.find_one(
                {"account_id": aid, "status": "pending"},
                {"_id": 1},
            )
            if pending is not None:
                self.ensure_account_task(aid)

    async def stop(self) -> None:
        """Cancel and await all tracked per-account channel creation tasks cleanly."""
        self._running = False
        for ev in self._account_wake.values():
            ev.set()
        tasks = list(self._account_tasks.values())
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._account_tasks.clear()

    def ensure_account_task(self, account_id: int) -> asyncio.Task[None] | None:
        """Start an explicit asyncio task for account_id if not already running."""
        if not self._running:
            return None
        aid = int(account_id)
        existing = self._account_tasks.get(aid)
        if existing is not None and not existing.done():
            ev = self._account_wake.setdefault(aid, asyncio.Event())
            ev.set()
            return existing
        self._account_wake.setdefault(aid, asyncio.Event()).set()
        task = asyncio.create_task(self._account_loop(aid), name=f"acc_create_{aid}")
        self._account_tasks[aid] = task
        return task

    def trigger(self) -> None:
        """Wake or spawn tasks for any unpaused accounts with pending channel creation work."""
        if not self._running:
            return
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self._trigger_async())
        except RuntimeError:
            pass

    async def _trigger_async(self) -> None:
        accounts = await self.db.list_accounts()
        for acc in accounts:
            aid = int(acc["user_id"])
            if acc.get("paused") or aid in self._pause_requested:
                continue
            pending = await self.db.channel_queue.find_one(
                {"account_id": aid, "status": "pending"},
                {"_id": 1},
            )
            if pending is not None:
                self.ensure_account_task(aid)

    async def enqueue_for_account(self, account_id: int) -> int:
        """Enqueue clone channels for every saved destination for a specific backup account."""
        channels = await self.db.list_channels()
        items: list[dict[str, Any]] = []
        for ch in channels:
            clones = ch.get("clones") or {}
            if str(account_id) in clones:
                continue
            items.append(
                {
                    "channel_title": ch.get("title") or f"Backup {ch['channel_id']}",
                    "account_id": int(account_id),
                    "dest_channel_id": int(ch["channel_id"]),
                }
            )
        count = await self.db.enqueue_channel_creations(items)
        if count > 0 and self._running:
            acc = await self.db.get_account(account_id)
            if not (acc and acc.get("paused")):
                self.ensure_account_task(account_id)
        return count

    async def enqueue_for_destinations(self, channels: list[dict[str, Any]]) -> int:
        """Enqueue clone channels for newly added destinations across all saved backup accounts."""
        accounts = await self.db.list_accounts()
        if not accounts or not channels:
            return 0
        items: list[dict[str, Any]] = []
        touched_accounts: set[int] = set()
        for ch in channels:
            clones = ch.get("clones") or {}
            for acc in accounts:
                aid = int(acc["user_id"])
                if str(aid) in clones:
                    continue
                items.append(
                    {
                        "channel_title": ch.get("title") or f"Backup {ch['channel_id']}",
                        "account_id": aid,
                        "dest_channel_id": int(ch["channel_id"]),
                    }
                )
                if not acc.get("paused"):
                    touched_accounts.add(aid)
        count = await self.db.enqueue_channel_creations(items)
        if count > 0 and self._running:
            for aid in touched_accounts:
                self.ensure_account_task(aid)
        return count

    async def pause_account(self, account_id: int) -> dict[str, Any] | None:
        """Pause channel creation and mirroring for account_id after finishing any current atomic step."""
        aid = int(account_id)
        self._pause_requested.add(aid)
        acc = await self.db.set_account_paused(aid, True)
        if acc is None:
            self._pause_requested.discard(aid)
            return None

        ev = self._account_wake.get(aid)
        if ev is not None:
            ev.set()

        task = self.get_runtime_task(aid)
        if task is not None and task is not asyncio.current_task():
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

        done, total = await self.db.count_account_channel_queue(aid)
        await self.db.upsert_account_task(
            aid,
            "create_channels",
            state="paused",
            done=done,
            total=total,
            now_text="Paused",
        )
        if self.clone_sync is not None:
            await self.clone_sync.pause_account_clones(aid)
        return acc

    async def resume_account(self, account_id: int) -> tuple[bool, str]:
        """Validate account session via get_me, then resume channel creation & mirroring.

        Returns (ok, status_message).
        """
        aid = int(account_id)
        acc = await self.db.get_account(aid)
        if acc is None:
            return False, "Account not found."

        existing_task = await self.db.get_account_task(aid, "create_channels")
        if existing_task and existing_task.get("state") == "error" and not existing_task.get("resumable", True):
            msg = existing_task.get("error_text") or "Session revoked or invalid. Remove and re-add the account."
            return False, msg

        client = self.user_sessions.get_session(aid)
        if client is None:
            try:
                from bot.security import SecretCipher  # avoid circular at import time if any
                cipher = self.user_sessions.cipher
                session_str = cipher.decrypt(acc["session_enc"])
                client = await self.user_sessions.add_session(aid, session_str)
            except Exception as exc:
                classified = classify_telegram_error(exc)
                resumable = not classified.is_session_fatal
                msg = (
                    classified.user_message
                    if classified.is_session_fatal
                    else "Session revoked or invalid. Remove and re-add the account."
                )
                await self.db.upsert_account_task(
                    aid,
                    "create_channels",
                    state="error",
                    error_id=classified.error_id,
                    error_text=msg,
                    now_text=msg,
                    resumable=False if classified.is_session_fatal else resumable,
                )
                return False, msg

        try:
            await with_flood_wait(
                client.get_me,
                method="get_me",
                bot_name=acc.get("name") or str(aid),
            )
        except Exception as exc:
            classified = classify_telegram_error(exc)
            resumable = not classified.is_session_fatal
            await self.db.upsert_account_task(
                aid,
                "create_channels",
                state="error",
                error_id=classified.error_id,
                error_text=classified.user_message,
                now_text=classified.user_message,
                resumable=resumable,
            )
            await self._notify_admins_account_error(aid, acc.get("name") or str(aid), classified.user_message)
            return False, classified.user_message

        self._pause_requested.discard(aid)
        await self.db.set_account_paused(aid, False)
        await self.db.prepare_account_channel_queue_for_resume(aid)
        done, total = await self.db.count_account_channel_queue(aid)
        state = "running" if done < total else "idle"
        now_text = (
            f"Creating channels: {done}/{total} created"
            if done < total
            else "Idle: all caught up"
        )
        await self.db.upsert_account_task(
            aid,
            "create_channels",
            state=state,
            done=done,
            total=total,
            error_id=None,
            error_text=None,
            now_text=now_text,
            resumable=True,
        )
        if done < total:
            self.ensure_account_task(aid)
        if self.clone_sync is not None:
            await self.clone_sync.resume_account_clones(aid)
        if self.backup_service is not None:
            self.backup_service.trigger_mirror()
        return True, "Account resumed."

    async def remove_account(self, account_id: int) -> None:
        """Stop account tasks, disconnect session, and delete DB session & clone mappings (keeps TG channels)."""
        aid = int(account_id)
        self._pause_requested.add(aid)
        ev = self._account_wake.get(aid)
        if ev is not None:
            ev.set()

        task = self.get_runtime_task(aid)
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
        self._account_tasks.pop(aid, None)
        self._account_wake.pop(aid, None)
        self._last_create_ts.pop(aid, None)
        self._pause_requested.discard(aid)

        # Remove runtime client from UserSessionPool without deleting any Telegram channels
        sess = self.user_sessions._sessions.pop(aid, None)
        if sess is not None:
            try:
                await sess.stop()
            except Exception:
                pass

        await self.db.delete_account_and_mappings(aid)

    async def process_one(self, account_id: int | None = None) -> bool:
        """Claim and execute one ready queue item. Returns True if an item was processed."""
        async with self._process_lock:
            item = await self.db.claim_next_channel_queue_item(account_id=account_id)
            if item is None:
                return False
            await self._execute_item(item, from_loop=False)
            return True

    async def _account_loop(self, account_id: int) -> None:
        wake = self._account_wake.setdefault(account_id, asyncio.Event())
        try:
            while self._running:
                acc = await self.db.get_account(account_id)
                if acc is None:
                    return
                if acc.get("paused") or account_id in self._pause_requested:
                    done, total = await self.db.count_account_channel_queue(account_id)
                    await self.db.upsert_account_task(
                        account_id,
                        "create_channels",
                        state="paused",
                        done=done,
                        total=total,
                        now_text="Paused",
                    )
                    return

                item = await self.db.claim_next_channel_queue_item(account_id=account_id)
                if item is None:
                    waiting = await self.db.channel_queue.find_one(
                        {"account_id": account_id, "status": "pending"},
                        {"_id": 1},
                    )
                    if waiting is not None:
                        wake.clear()
                        try:
                            await asyncio.wait_for(wake.wait(), timeout=5.0)
                        except asyncio.TimeoutError:
                            pass
                        continue
                    done, total = await self.db.count_account_channel_queue(account_id)
                    await self.db.upsert_account_task(
                        account_id,
                        "create_channels",
                        state="idle",
                        done=done,
                        total=total,
                        current_channel="",
                        now_text="Idle: all caught up",
                    )
                    return

                # Wait CHANNEL_CREATE_INTERVAL (default 45s) between creations, interruptible by Pause/Stop
                last_ts = self._last_create_ts.get(account_id)
                interval = self.config.effective_channel_create_interval
                if last_ts is not None and interval > 0.0:
                    rem = interval - (time.monotonic() - last_ts)
                    if rem > 0:
                        done, total = await self.db.count_account_channel_queue(account_id)
                        await self.db.upsert_account_task(
                            account_id,
                            "create_channels",
                            state="running",
                            done=done,
                            total=total,
                            current_channel=str(item["channel_title"]),
                            now_text=f"Creating channels: {done}/{total} created (current: {item['channel_title']})",
                        )
                        wake.clear()
                        try:
                            await asyncio.wait_for(wake.wait(), timeout=rem)
                        except asyncio.TimeoutError:
                            pass
                        if not self._running or account_id in self._pause_requested or (
                            (await self.db.get_account(account_id) or {}).get("paused")
                        ):
                            await self.db.release_channel_queue_item_to_pending(item["_id"])
                            done, total = await self.db.count_account_channel_queue(account_id)
                            await self.db.upsert_account_task(
                                account_id,
                                "create_channels",
                                state="paused",
                                done=done,
                                total=total,
                                now_text="Paused",
                            )
                            return

                should_continue = await self._execute_item(item, from_loop=True)
                self._last_create_ts[account_id] = time.monotonic()
                if not should_continue:
                    return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("Account creation loop %s crashed unexpectedly: %s", account_id, exc)
            classified = classify_telegram_error(exc)
            await self.db.upsert_account_task(
                account_id,
                "create_channels",
                state="error",
                error_id=classified.error_id,
                error_text=classified.user_message,
                now_text=classified.user_message,
                resumable=not classified.is_session_fatal,
            )
            acc = await self.db.get_account(account_id)
            acc_name = (acc.get("name") if acc else None) or str(account_id)
            await self._notify_admins_account_error(account_id, acc_name, classified.user_message)
        finally:
            self._account_tasks.pop(account_id, None)

    async def _execute_item(self, item: dict[str, Any], *, from_loop: bool) -> bool:
        """Execute one claimed channel_queue item. Returns False if task should stop."""
        item_id = item["_id"]
        account_id = int(item["account_id"])
        dest_id = int(item["dest_channel_id"])
        title = str(item["channel_title"])
        attempts = int(item.get("attempts", 1))

        acc = await self.db.get_account(account_id)
        acc_name = (acc.get("name") if acc else None) or str(account_id)
        done, total = await self.db.count_account_channel_queue(account_id)
        await self.db.upsert_account_task(
            account_id,
            "create_channels",
            state="running",
            done=done,
            total=total,
            current_channel=title,
            now_text=f"Creating channels: {done}/{total} created (current: {title})",
            error_id=None,
            error_text=None,
            resumable=True,
        )

        client = self.user_sessions.get_session(account_id)
        if client is None:
            err = "Session revoked or invalid. Remove and re-add the account."
            await self.db.release_channel_queue_item_to_pending(item_id, error=err)
            await self.db.upsert_account_task(
                account_id,
                "create_channels",
                state="error",
                error_id="SESSION_OFFLINE",
                error_text=err,
                now_text=err,
                resumable=False,
            )
            await self._notify_admins_account_error(account_id, acc_name, err)
            return False

        try:
            created = await client.create_channel(title=title, description="")
            created_id = int(created.id)
            await self.db.set_account_last_activity(account_id)
            await self.db.set_channel_clone(dest_id, account_id, created_id)
            await self.db.mark_channel_queue_done(item_id, created_id)

            main_ch = await self.db.get_channel(dest_id)
            main_title = str((main_ch.get("title") if main_ch else None) or title)
            await self.db.upsert_clone_link(
                account_id=account_id,
                main_channel_id=dest_id,
                main_title=main_title,
                clone_channel_id=created_id,
                clone_title=title,
                state="promoting",
                cursor_main_id=0,
                head_main_id=0,
            )

            # Promote all enabled worker bots using ONLY this backup account's OWN session
            enabled_bots = await self.db.list_bots(enabled_only=True)
            clone_promote_error: str | None = None
            for bot_doc in enabled_bots:
                ok, reason = await self.promoter.promote_bot_with_session(
                    client,
                    bot_doc,
                    created_id,
                    privileges=WORKER_PRIVILEGES,
                    record_dest=False,
                    session_role="backup",
                )
                if not ok:
                    reason_text = reason or "Backup account failed to promote worker in clone channel"
                    log.warning(
                        "Failed promoting worker %s in backup clone %s: %s",
                        bot_doc.get("bot_id"),
                        created_id,
                        reason_text,
                    )
                    if clone_promote_error is None:
                        clone_promote_error = reason_text

            done_after, total_after = await self.db.count_account_channel_queue(account_id)
            if clone_promote_error is not None:
                await self.db.update_clone_link(
                    created_id,
                    state="error",
                    error_reason=clone_promote_error,
                )
                await self.db.upsert_account_task(
                    account_id,
                    "create_channels",
                    state="error",
                    done=done_after,
                    total=total_after,
                    current_channel=title,
                    error_id="CLONE_PROMOTE_FAILED",
                    error_text=clone_promote_error,
                    now_text=f"Clone '{title}': {clone_promote_error}",
                    resumable=True,
                )
                await self._notify_admins_account_error(account_id, acc_name, f"Clone '{title}': {clone_promote_error}")
                return False

            if self.clone_sync is not None:
                await self.clone_sync.on_clone_created_and_promoted(
                    account_id=account_id,
                    main_channel_id=dest_id,
                    main_title=main_title,
                    clone_channel_id=created_id,
                    clone_title=title,
                )
            else:
                await self.db.update_clone_link(created_id, state="catching_up")

            await self.db.upsert_account_task(
                account_id,
                "create_channels",
                state="running" if done_after < total_after else "idle",
                done=done_after,
                total=total_after,
                current_channel="" if done_after >= total_after else title,
                now_text=(
                    f"Creating channels: {done_after}/{total_after} created"
                    if done_after < total_after
                    else "Idle: all caught up"
                ),
            )
            log.info(
                "Created backup clone %s (%s) for destination %s in account %s",
                created_id,
                title,
                dest_id,
                account_id,
            )
            return True
        except Exception as exc:
            classified = classify_telegram_error(exc, channel_name=title)
            await self.db.set_account_last_activity(account_id)

            if classified.is_flood:
                wait_s = classified.wait_seconds
                if wait_s <= _FLOOD_MAX_AUTO_WAIT_SECONDS:
                    wait_msg = f"Waiting: FloodWait, resumes in {_format_wait_duration(wait_s)}"
                    await self.db.upsert_account_task(
                        account_id,
                        "create_channels",
                        state="running",
                        now_text=wait_msg,
                    )
                    await asyncio.sleep(wait_s + 1)
                    if from_loop:
                        await self.db.release_channel_queue_item_to_pending(item_id, error=wait_msg)
                        if account_id in self._pause_requested:
                            await self.db.upsert_account_task(
                                account_id,
                                "create_channels",
                                state="paused",
                                now_text="Paused",
                            )
                            return False
                        return True
                    await self._handle_failure(item_id, attempts, format_rpc_error(exc), flood_wait_s=0)
                    return True

                # FloodWait > 10 minutes: stop task and prompt admin to resume later
                await self.db.release_channel_queue_item_to_pending(item_id, error=classified.user_message)
                await self.db.upsert_account_task(
                    account_id,
                    "create_channels",
                    state="error",
                    error_id=classified.error_id,
                    error_text=classified.user_message,
                    now_text=classified.user_message,
                    resumable=True,
                )
                await self._notify_admins_account_error(account_id, acc_name, classified.user_message)
                return False

            # Non-retryable / fatal Telegram error: store human reason, stop & do NOT retry in background
            await self.db.release_channel_queue_item_to_pending(item_id, error=classified.user_message)
            resumable = not classified.is_session_fatal
            await self.db.upsert_account_task(
                account_id,
                "create_channels",
                state="error",
                error_id=classified.error_id,
                error_text=classified.user_message,
                now_text=classified.user_message,
                resumable=resumable,
            )
            await self._notify_admins_account_error(account_id, acc_name, classified.user_message)
            return False

    async def _handle_failure(
        self,
        item_id: Any,
        attempts: int,
        error: str,
        flood_wait_s: int,
    ) -> None:
        if attempts >= self.config.channel_create_max_attempts:
            await self.db.mark_channel_queue_failed(item_id, error)
            log.error("Channel queue item %s permanently failed: %s", item_id, error)
            return

        backoff_s = min(10 * (2 ** max(0, attempts - 1)), 300) + flood_wait_s
        retry_at = utcnow() + timedelta(seconds=backoff_s)
        await self.db.reschedule_channel_queue_item(item_id, retry_at, error)
        log.warning(
            "Channel queue item %s rescheduled in %ss (attempt %s/%s): %s",
            item_id,
            backoff_s,
            attempts,
            self.config.channel_create_max_attempts,
            error,
        )

    async def _notify_admins_account_error(
        self,
        account_id: int,
        account_name: str,
        reason: str,
    ) -> None:
        """Notify all admins by DM and post an audit line to LOG_CHANNEL_ID."""
        audit_text = (
            f"Backup account error - {esc(account_name)} (<code>{account_id}</code>): {esc(reason)}"
        )
        if self.logger_service is not None:
            try:
                await self.logger_service.log_audit(audit_text)
            except Exception as exc:
                log.warning("Failed queueing account error log: %s", exc)

        if self.manager_client is not None:
            dm_text = (
                f"<b>Backup Account Error</b>\n\n"
                f"Account: <b>{esc(account_name)}</b> (<code>{account_id}</code>)\n"
                f"Reason: {esc(reason)}"
            )
            try:
                admins = await self.db.list_admins()
            except Exception:
                admins = []
            for adm in admins:
                try:
                    await send_ui(self.manager_client, int(adm["user_id"]), dm_text)
                except Exception:
                    pass
