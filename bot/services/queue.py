"""Mongo-backed per-account clone channel creation/reuse queue with pause/resume and error handling."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import timedelta
from typing import Any
from uuid import uuid4

from pyrogram import Client

from bot.config import Config
from bot.db import Database, utcnow
from bot.services.channel_matcher import (
    DialogCandidate,
    DialogTitleIndex,
    build_dialog_title_index,
    count_real_channel_messages,
    match_main_channel,
    normalize_main_kind,
)
from bot.services.clients import UserSessionPool
from bot.services.promoter import PromoterService, WORKER_PRIVILEGES
from bot.ui.menus import (
    clone_candidates_choice_menu,
    clone_connect_failed_menu,
    clone_nonempty_choice_menu,
)
from bot.ui.sender import send_ui
from bot.utils.flood import (
    _format_wait_duration,
    classify_telegram_error,
    format_rpc_error,
    is_session_fatal_error,
    with_flood_wait,
)
from bot.utils.fonts import esc

log = logging.getLogger(__name__)

_FLOOD_MAX_AUTO_WAIT_SECONDS = 600


class ChannelQueueService:
    """Manages per-account clone search/reuse, channel creation, and worker promotion tasks."""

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
        self._account_index: dict[int, DialogTitleIndex] = {}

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
        self._account_index.clear()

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
        """Enqueue clone search/creation items for every saved destination for account_id."""
        channels = await self.db.list_channels()
        items: list[dict[str, Any]] = []
        for ch in channels:
            clones = ch.get("clones") or {}
            if str(account_id) in clones:
                continue
            items.append(
                {
                    "channel_title": ch.get("title") or f"Backup {ch['channel_id']}",
                    "channel_type": ch.get("type") or "channel",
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
        """Enqueue clone search/creation items for newly added destinations across all backup accounts."""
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
                        "channel_type": ch.get("type") or "channel",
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
        """Pause channel search/creation and mirroring for account_id after current atomic step."""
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
        """Validate account session via get_me, then resume channel creation & mirroring."""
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
        self._account_index.pop(aid, None)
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
        """Stop account tasks, disconnect session, and delete DB session & clone mappings."""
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
        self._account_index.pop(aid, None)
        self._pause_requested.discard(aid)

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
            aid = int(item["account_id"])
            remaining_pending = await self.db.channel_queue.count_documents(
                {"account_id": aid, "status": "pending"}
            )
            if remaining_pending == 0:
                self._account_index.pop(aid, None)
            return True

    async def _get_or_build_index(
        self,
        account_id: int,
        client: Client,
        acc_name: str,
    ) -> DialogTitleIndex:
        idx = self._account_index.get(account_id)
        if idx is None:
            idx = await build_dialog_title_index(client, bot_name=acc_name)
            self._account_index[account_id] = idx
        return idx

    async def _excluded_clone_target_ids(self, dest_id: int) -> set[int]:
        """Return M itself, all saved destination IDs, and all existing clone channel IDs."""
        excluded: set[int] = {int(dest_id)}
        for ch in await self.db.list_channels():
            excluded.add(int(ch["channel_id"]))
        for lnk in await self.db.list_clone_links(require_channel_id=True):
            if lnk.get("clone_channel_id") is not None:
                excluded.add(int(lnk["clone_channel_id"]))
        return excluded

    async def _account_loop(self, account_id: int) -> None:
        wake = self._account_wake.setdefault(account_id, asyncio.Event())
        self._account_index.pop(account_id, None)
        processed_any = False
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
                    awaiting_doc = await self.db.channel_queue.find_one(
                        {"account_id": account_id, "status": "awaiting_choice"}
                    )
                    final_now = (
                        f"Waiting for your choice: {awaiting_doc['channel_title']}"
                        if awaiting_doc is not None
                        else "Idle: all caught up"
                    )
                    await self.db.upsert_account_task(
                        account_id,
                        "create_channels",
                        state="idle",
                        done=done,
                        total=total,
                        current_channel=str(awaiting_doc["channel_title"]) if awaiting_doc else "",
                        now_text=final_now,
                    )
                    if processed_any:
                        await self._emit_run_report(account_id, acc.get("name") or str(account_id))
                    return

                processed_any = True
                should_continue = await self._execute_item(item, from_loop=True)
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
            self._account_index.pop(account_id, None)

    async def _execute_item(self, item: dict[str, Any], *, from_loop: bool) -> bool:
        """Search existing same-name channels first; connect 1, ask on >1, or create if 0."""
        item_id = item["_id"]
        account_id = int(item["account_id"])
        dest_id = int(item["dest_channel_id"])
        title = str(item["channel_title"])
        clone_job = str(item.get("clone_job") or uuid4().hex[:10])
        if not item.get("clone_job"):
            await self.db._retry(
                "backfill_clone_job",
                lambda: self.db.channel_queue.update_one({"_id": item_id}, {"$set": {"clone_job": clone_job}}),
            )

        acc = await self.db.get_account(account_id)
        acc_name = (acc.get("name") if acc else None) or str(account_id)
        main_ch = await self.db.get_channel(dest_id)
        main_title = str((main_ch.get("title") if main_ch else None) or title)
        main_type = str(item.get("channel_type") or (main_ch.get("type") if main_ch else None) or "channel")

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

        done, total = await self.db.count_account_channel_queue(account_id)
        note_text: str | None = item.get("note")

        if not item.get("force_create"):
            await self.db.upsert_account_task(
                account_id,
                "create_channels",
                state="running",
                done=done,
                total=total,
                current_channel=title,
                now_text=f"Searching for existing channel: {title}",
                error_id=None,
                error_text=None,
                resumable=True,
            )
            try:
                idx = await self._get_or_build_index(account_id, client, acc_name)
                excluded = await self._excluded_clone_target_ids(dest_id)
                matches, skipped_notes = await match_main_channel(
                    idx,
                    main_channel_id=dest_id,
                    title=title,
                    main_type=main_type,
                    excluded_ids=excluded,
                    client=client,
                    bot_name=acc_name,
                )
            except Exception as exc:
                classified = classify_telegram_error(exc, channel_name=title)
                await self.db.release_channel_queue_item_to_pending(item_id, error=classified.user_message)
                await self.db.upsert_account_task(
                    account_id,
                    "create_channels",
                    state="error",
                    error_id=classified.error_id,
                    error_text=classified.user_message,
                    now_text=classified.user_message,
                    resumable=not classified.is_session_fatal,
                )
                await self._notify_admins_account_error(account_id, acc_name, classified.user_message)
                return False

            if skipped_notes:
                note_text = "; ".join(skipped_notes)

            if len(matches) == 1:
                cand = matches[0]
                idx.mark_consumed(cand.id)
                return await self._connect_existing_clone(
                    item=item,
                    clone_job=clone_job,
                    candidate=cand,
                    client=client,
                    acc=acc,
                    main_title=main_title,
                    note=note_text,
                )

            if len(matches) > 1:
                cand_dicts = [c.to_dict() for c in matches]
                await self.db.mark_channel_queue_awaiting_choice(
                    item_id,
                    clone_job=clone_job,
                    account_id=account_id,
                    dest_channel_id=dest_id,
                    main_title=main_title,
                    candidates=cand_dicts,
                    note=note_text,
                )
                done_now, total_now = await self.db.count_account_channel_queue(account_id)
                await self.db.upsert_account_task(
                    account_id,
                    "create_channels",
                    state="running",
                    done=done_now,
                    total=total_now,
                    current_channel=title,
                    now_text=f"Waiting for your choice: {title}",
                )
                await self._dm_admins(
                    *clone_candidates_choice_menu(clone_job, acc_name, main_title, dest_id, cand_dicts)
                )
                return True

        # 0 matches (or force_create): create a brand new clone channel
        return await self._create_new_clone_for_item(
            item=item,
            clone_job=clone_job,
            client=client,
            acc=acc,
            main_title=main_title,
            main_type=main_type,
            note=note_text,
            from_loop=from_loop,
        )

    async def _create_new_clone_for_item(
        self,
        *,
        item: dict[str, Any],
        clone_job: str,
        client: Client,
        acc: dict[str, Any] | None,
        main_title: str,
        main_type: str,
        note: str | None,
        from_loop: bool,
    ) -> bool:
        item_id = item["_id"]
        account_id = int(item["account_id"])
        dest_id = int(item["dest_channel_id"])
        title = str(item["channel_title"])
        attempts = int(item.get("attempts", 1))
        acc_name = (acc.get("name") if acc else None) or str(account_id)
        wake = self._account_wake.setdefault(account_id, asyncio.Event())

        done, total = await self.db.count_account_channel_queue(account_id)
        await self.db.upsert_account_task(
            account_id,
            "create_channels",
            state="running",
            done=done,
            total=total,
            current_channel=title,
            now_text=f"Creating: {title}",
            error_id=None,
            error_text=None,
            resumable=True,
        )

        # Enforce CHANNEL_CREATE_INTERVAL (default 45s) ONLY between actual creations
        if from_loop:
            last_ts = self._last_create_ts.get(account_id)
            interval = self.config.effective_channel_create_interval
            if last_ts is not None and interval > 0.0:
                rem = interval - (time.monotonic() - last_ts)
                if rem > 0:
                    wake.clear()
                    try:
                        await asyncio.wait_for(wake.wait(), timeout=rem)
                    except asyncio.TimeoutError:
                        pass
                    if (
                        not self._running
                        or account_id in self._pause_requested
                        or ((await self.db.get_account(account_id) or {}).get("paused"))
                    ):
                        await self.db.release_channel_queue_item_to_pending(item_id)
                        done_p, total_p = await self.db.count_account_channel_queue(account_id)
                        await self.db.upsert_account_task(
                            account_id,
                            "create_channels",
                            state="paused",
                            done=done_p,
                            total=total_p,
                            now_text="Paused",
                        )
                        return False

        try:
            if normalize_main_kind(main_type) == "megagroup" and hasattr(client, "create_supergroup"):
                created = await client.create_supergroup(title=title, description="")
            else:
                created = await client.create_channel(title=title, description="")
            self._last_create_ts[account_id] = time.monotonic()
            created_id = int(created.id)
            await self.db.set_account_last_activity(account_id)
            await self.db.set_account_create_restricted(account_id, False)
            await self.db.set_channel_clone(dest_id, account_id, created_id)
            await self.db.mark_channel_queue_done(item_id, created_id, decision="created", note=note)

            idx = self._account_index.get(account_id)
            if idx is not None:
                idx.mark_created(chat_id=created_id, title=title, kind=normalize_main_kind(main_type))

            await self.db.upsert_clone_link(
                account_id=account_id,
                main_channel_id=dest_id,
                main_title=main_title,
                clone_channel_id=created_id,
                clone_title=title,
                state="promoting",
                cursor_main_id=0,
                head_main_id=0,
                origin="created",
                clone_job=clone_job,
            )

            promo_ok, promo_err = await self._promote_workers_in_clone(
                client=client,
                account_id=account_id,
                acc_name=acc_name,
                clone_channel_id=created_id,
                title=title,
            )
            done_after, total_after = await self.db.count_account_channel_queue(account_id)
            if not promo_ok:
                await self.db.upsert_account_task(
                    account_id,
                    "create_channels",
                    state="error",
                    done=done_after,
                    total=total_after,
                    current_channel=title,
                    error_id="CLONE_PROMOTE_FAILED",
                    error_text=promo_err,
                    now_text=f"Clone '{title}': {promo_err}",
                    resumable=True,
                )
                await self._notify_admins_account_error(account_id, acc_name, f"Clone '{title}': {promo_err}")
                return False

            if self.clone_sync is not None:
                await self.clone_sync.on_clone_created_and_promoted(
                    account_id=account_id,
                    main_channel_id=dest_id,
                    main_title=main_title,
                    clone_channel_id=created_id,
                    clone_title=title,
                    origin="created",
                    clone_job=clone_job,
                )
            else:
                await self.db.update_clone_link(created_id, state="catching_up", origin="created")

            await self.db.upsert_account_task(
                account_id,
                "create_channels",
                state="running" if done_after < total_after else "idle",
                done=done_after,
                total=total_after,
                current_channel="" if done_after >= total_after else title,
                now_text=(
                    f"Creating: {title}"
                    if done_after < total_after
                    else "Idle: all caught up"
                ),
            )
            if self.logger_service is not None:
                await self.logger_service.log_audit(
                    f"Backup {esc(acc_name)}: created new {esc(title)} (<code>{created_id}</code>) for {esc(main_title)}"
                )
            return True
        except Exception as exc:
            self._last_create_ts[account_id] = time.monotonic()
            classified = classify_telegram_error(exc, channel_name=title)
            await self.db.set_account_last_activity(account_id)
            if classified.is_channel_restricted:
                await self.db.set_account_create_restricted(account_id, True)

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

    async def _connect_existing_clone(
        self,
        *,
        item: dict[str, Any],
        clone_job: str,
        candidate: DialogCandidate,
        client: Client,
        acc: dict[str, Any] | None,
        main_title: str,
        note: str | None = None,
        pre_level_mode: str | None = None,
        from_loop: bool = True,
    ) -> bool:
        """Check message emptiness, handle non-empty policy, promote workers, and link existing clone."""
        item_id = item["_id"]
        account_id = int(item["account_id"])
        dest_id = int(item["dest_channel_id"])
        title = str(item["channel_title"])
        acc_name = (acc.get("name") if acc else None) or str(account_id)

        level_mode = pre_level_mode
        if level_mode is None:
            real_count = await count_real_channel_messages(client, candidate.id, bot_name=acc_name)
            if real_count == 0:
                level_mode = "level"
            else:
                policy = self.config.connect_nonempty_default
                if policy in ("level", "skip"):
                    level_mode = policy
                else:
                    await self.db.mark_channel_queue_awaiting_choice(
                        item_id,
                        clone_job=clone_job,
                        account_id=account_id,
                        dest_channel_id=dest_id,
                        main_title=main_title,
                        candidates=[candidate.to_dict()],
                        pending_candidate_id=candidate.id,
                        pending_msg_count=real_count,
                        note=note,
                    )
                    done_now, total_now = await self.db.count_account_channel_queue(account_id)
                    await self.db.upsert_account_task(
                        account_id,
                        "create_channels",
                        state="running",
                        done=done_now,
                        total=total_now,
                        current_channel=title,
                        now_text=f"Waiting for your choice: {title}",
                    )
                    await self._dm_admins(
                        *clone_nonempty_choice_menu(clone_job, candidate.title, candidate.id, real_count)
                    )
                    return True

        await self.db.set_account_last_activity(account_id)
        await self.db.upsert_clone_link(
            account_id=account_id,
            main_channel_id=dest_id,
            main_title=main_title,
            clone_channel_id=candidate.id,
            clone_title=candidate.title,
            state="promoting",
            cursor_main_id=0,
            head_main_id=0,
            origin="connected",
            clone_job=clone_job,
        )

        promo_ok, promo_err = await self._promote_workers_in_clone(
            client=client,
            account_id=account_id,
            acc_name=acc_name,
            clone_channel_id=candidate.id,
            title=candidate.title,
        )
        if not promo_ok:
            reason_txt = promo_err or "Failed promoting workers in existing channel"
            await self.db.mark_channel_queue_failed(item_id, reason_txt)
            can_create = not bool(acc and acc.get("create_restricted", False))
            await self.db.upsert_account_task(
                account_id,
                "create_channels",
                state="error",
                error_id="CLONE_CONNECT_PROMOTE_FAILED",
                error_text=reason_txt,
                now_text=f"Clone '{candidate.title}': {reason_txt}",
                resumable=True,
            )
            await self._dm_admins(
                *clone_connect_failed_menu(
                    clone_job,
                    acc_name,
                    candidate.title,
                    candidate.id,
                    reason_txt,
                    can_create=can_create,
                )
            )
            if self.logger_service is not None:
                await self.logger_service.log_audit(
                    f"Backup {esc(acc_name)}: failed connecting existing {esc(candidate.title)} "
                    f"(<code>{candidate.id}</code>) for {esc(main_title)}: {esc(reason_txt)}"
                )
            return True

        await self.db.set_channel_clone(dest_id, account_id, candidate.id)
        await self.db.mark_channel_queue_done(item_id, candidate.id, decision="connected", note=note)

        idx = self._account_index.get(account_id)
        if idx is not None:
            idx.mark_consumed(candidate.id)

        skip_level = level_mode == "skip"
        if self.clone_sync is not None:
            await self.clone_sync.on_clone_created_and_promoted(
                account_id=account_id,
                main_channel_id=dest_id,
                main_title=main_title,
                clone_channel_id=candidate.id,
                clone_title=candidate.title,
                origin="connected",
                skip_level=skip_level,
                clone_job=clone_job,
            )
        else:
            await self.db.update_clone_link(
                candidate.id,
                state="live" if skip_level else "catching_up",
                origin="connected",
            )

        done_after, total_after = await self.db.count_account_channel_queue(account_id)
        await self.db.upsert_account_task(
            account_id,
            "create_channels",
            state="running" if done_after < total_after else "idle",
            done=done_after,
            total=total_after,
            current_channel=title,
            now_text=f"Connected existing: {candidate.title}",
        )
        if self.logger_service is not None:
            await self.logger_service.log_audit(
                f"Backup {esc(acc_name)}: connected existing {esc(candidate.title)} "
                f"(<code>{candidate.id}</code>) for {esc(main_title)}"
            )
        return True

    async def _promote_workers_in_clone(
        self,
        *,
        client: Client,
        account_id: int,
        acc_name: str,
        clone_channel_id: int,
        title: str,
    ) -> tuple[bool, str | None]:
        """Promote every enabled worker bot inside clone_channel_id using ONLY backup session."""
        enabled_bots = await self.db.list_bots(enabled_only=True)
        clone_promote_error: str | None = None
        for bot_doc in enabled_bots:
            ok, reason = await self.promoter.promote_bot_with_session(
                client,
                bot_doc,
                int(clone_channel_id),
                privileges=WORKER_PRIVILEGES,
                record_dest=False,
                session_role="backup",
            )
            if not ok:
                reason_text = reason or "Backup account failed to promote worker in clone channel"
                log.warning(
                    "Failed promoting worker %s in backup clone %s (%s): %s",
                    bot_doc.get("bot_id"),
                    clone_channel_id,
                    acc_name,
                    reason_text,
                )
                if clone_promote_error is None:
                    clone_promote_error = reason_text
        if clone_promote_error is not None:
            await self.db.update_clone_link(
                int(clone_channel_id),
                state="error",
                error_reason=clone_promote_error,
            )
            return False, clone_promote_error
        return True, None

    # ------------------------------------------------------------------
    # INTERACTIVE CHOICE RESOLVERS (cn_pick / cn_level / cn_skip / cn_new)
    # ------------------------------------------------------------------
    async def resolve_pick_candidate(
        self,
        clone_job: str,
        chosen_channel_id: int,
    ) -> tuple[str, str, tuple[str, Any] | None]:
        """Resolve multi-candidate selection; returns (status_tag, message, optional_followup_menu).

        status_tag: 'connected' | 'need_level_choice' | 'busy' | 'error'
        """
        item = await self.db.get_channel_queue_by_clone_job(clone_job)
        if item is None or item.get("status") != "awaiting_choice":
            return "error", "This choice request is no longer pending.", None

        cid = int(chosen_channel_id)
        existing_clone = await self.db.get_clone_link(cid)
        if existing_clone is not None and existing_clone.get("state") != "awaiting_choice":
            return "busy", "That channel is already connected to another clone.", None
        saved_dest = await self.db.get_channel(cid)
        if saved_dest is not None:
            return "busy", "Cannot use a saved destination channel as a clone.", None

        cand_raw = next((c for c in (item.get("candidates") or []) if int(c["id"]) == cid), None)
        if cand_raw is None:
            return "error", "Candidate channel not found in this choice.", None
        cand = DialogCandidate.from_dict(cand_raw)

        aid = int(item["account_id"])
        acc = await self.db.get_account(aid)
        client = self.user_sessions.get_session(aid)
        if client is None:
            return "error", "Backup account session is offline or invalid.", None

        acc_name = (acc.get("name") if acc else None) or str(aid)
        main_ch = await self.db.get_channel(int(item["dest_channel_id"]))
        main_title = str((main_ch.get("title") if main_ch else None) or item["channel_title"])

        real_count = await count_real_channel_messages(client, cand.id, bot_name=acc_name)
        if real_count > 0 and self.config.connect_nonempty_default == "ask":
            await self.db.mark_channel_queue_awaiting_choice(
                item["_id"],
                clone_job=clone_job,
                account_id=aid,
                dest_channel_id=int(item["dest_channel_id"]),
                main_title=main_title,
                candidates=item.get("candidates") or [],
                pending_candidate_id=cand.id,
                pending_msg_count=real_count,
                note=item.get("note"),
            )
            menu = clone_nonempty_choice_menu(clone_job, cand.title, cand.id, real_count)
            return "need_level_choice", "Channel is non-empty.", menu

        policy = self.config.connect_nonempty_default if real_count > 0 else "level"
        await self._connect_existing_clone(
            item=item,
            clone_job=clone_job,
            candidate=cand,
            client=client,
            acc=acc,
            main_title=main_title,
            note=item.get("note"),
            pre_level_mode=policy,
            from_loop=False,
        )
        fresh = await self.db._retry(
            "get_item_after_pick",
            lambda: self.db.channel_queue.find_one({"_id": item["_id"]}),
        )
        if fresh and fresh.get("status") == "done":
            await self._maybe_refresh_final_status_after_choice(aid, acc_name)
            return "connected", f"Connected existing channel {cand.title} ({cand.id}).", None
        err = (fresh.get("error") if fresh else None) or "Connection failed."
        can_create = not bool(acc and acc.get("create_restricted", False))
        return (
            "error",
            err,
            clone_connect_failed_menu(clone_job, acc_name, cand.title, cand.id, err, can_create=can_create),
        )

    async def resolve_nonempty_action(
        self,
        clone_job: str,
        *,
        skip_level: bool,
    ) -> tuple[bool, str, tuple[str, Any] | None]:
        """Connect pending non-empty candidate with 'level' or 'skip' strategy."""
        item = await self.db.get_channel_queue_by_clone_job(clone_job)
        if item is None or item.get("status") != "awaiting_choice":
            return False, "This choice request is no longer pending.", None

        cid = item.get("pending_candidate_id")
        if cid is None:
            return False, "No channel selected yet.", None
        cid_int = int(cid)

        existing_clone = await self.db.get_clone_link(cid_int)
        if existing_clone is not None and existing_clone.get("state") != "awaiting_choice":
            return False, "That channel was already connected to another clone.", None

        cand_raw = next((c for c in (item.get("candidates") or []) if int(c["id"]) == cid_int), None)
        cand = (
            DialogCandidate.from_dict(cand_raw)
            if cand_raw is not None
            else DialogCandidate(
                id=cid_int,
                title=str(item["channel_title"]),
                kind=normalize_main_kind(item.get("channel_type")),
                role="creator",
                can_add_admins=True,
                members_count=0,
            )
        )

        aid = int(item["account_id"])
        acc = await self.db.get_account(aid)
        client = self.user_sessions.get_session(aid)
        if client is None:
            return False, "Backup account session is offline or invalid.", None

        acc_name = (acc.get("name") if acc else None) or str(aid)
        main_ch = await self.db.get_channel(int(item["dest_channel_id"]))
        main_title = str((main_ch.get("title") if main_ch else None) or item["channel_title"])

        await self._connect_existing_clone(
            item=item,
            clone_job=clone_job,
            candidate=cand,
            client=client,
            acc=acc,
            main_title=main_title,
            note=item.get("note"),
            pre_level_mode="skip" if skip_level else "level",
            from_loop=False,
        )
        fresh = await self.db._retry(
            "get_item_after_nonempty",
            lambda: self.db.channel_queue.find_one({"_id": item["_id"]}),
        )
        if fresh and fresh.get("status") == "done":
            await self._maybe_refresh_final_status_after_choice(aid, acc_name)
            mode_label = "Skip Leveling (live only)" if skip_level else "Level it up (catching up)"
            return True, f"Connected {cand.title} ({cand.id}) - {mode_label}.", None

        err = (fresh.get("error") if fresh else None) or "Connection failed."
        can_create = not bool(acc and acc.get("create_restricted", False))
        return (
            False,
            err,
            clone_connect_failed_menu(clone_job, acc_name, cand.title, cand.id, err, can_create=can_create),
        )

    async def resolve_create_new(self, clone_job: str) -> tuple[bool, str]:
        """Convert an awaiting_choice or failed-connect item into a fresh channel creation task."""
        item = await self.db.get_channel_queue_by_clone_job(clone_job)
        if item is None or item.get("status") not in ("awaiting_choice", "failed"):
            return False, "This choice request is no longer active."

        aid = int(item["account_id"])
        acc = await self.db.get_account(aid)
        if acc is None:
            return False, "Backup account not found."
        if acc.get("create_restricted"):
            return False, "This account is restricted from creating channels on Telegram."

        await self.db.clone_links.delete_many(
            {"account_id": aid, "main_channel_id": int(item["dest_channel_id"]), "state": "awaiting_choice"}
        )
        await self.db._retry(
            "queue_force_create_new",
            lambda: self.db.channel_queue.update_one(
                {"_id": item["_id"]},
                {
                    "$set": {
                        "status": "pending",
                        "force_create": True,
                        "candidates": [],
                        "pending_candidate_id": None,
                        "pending_msg_count": 0,
                        "next_retry_at": None,
                        "error": None,
                        "updated_at": utcnow(),
                    }
                },
            ),
        )
        if self._running and not acc.get("paused"):
            self.ensure_account_task(aid)
        return True, f"Creating a new clone channel for {item['channel_title']}."

    async def _maybe_refresh_final_status_after_choice(self, account_id: int, acc_name: str) -> None:
        remaining = await self.db.channel_queue.count_documents(
            {"account_id": int(account_id), "status": {"$in": ["pending", "creating", "awaiting_choice"]}}
        )
        if remaining == 0:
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
            await self._emit_run_report(account_id, acc_name)

    async def _emit_run_report(self, account_id: int, acc_name: str) -> None:
        breakdown = await self.db.count_account_channel_queue_breakdown(account_id)
        if breakdown["total"] <= 0:
            return
        summary = (
            f"Clones: {breakdown['total']} total, "
            f"{breakdown['connected']} connected (existing), "
            f"{breakdown['created']} created, "
            f"{breakdown['failed_or_waiting']} failed or waiting"
        )
        details = ""
        if breakdown["notes"]:
            details = "\n" + "\n".join(f"• {esc(n)}" for n in breakdown["notes"])
        if self.logger_service is not None:
            await self.logger_service.log_audit(
                f"Backup {esc(acc_name)} (<code>{account_id}</code>) - {summary}{details}"
            )
        if self.manager_client is not None:
            await self._dm_admins(
                f"<b>Clone Setup Report</b>\n\n"
                f"Account: <b>{esc(acc_name)}</b> (<code>{account_id}</code>)\n"
                f"{esc(summary)}{details}",
                None,
            )

    async def _dm_admins(self, text: str, reply_markup: Any | None = None) -> None:
        if self.manager_client is None:
            return
        try:
            admins = await self.db.list_admins()
        except Exception:
            admins = []
        for adm in admins:
            try:
                await send_ui(self.manager_client, int(adm["user_id"]), text, reply_markup=reply_markup)
            except Exception:
                pass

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

        dm_text = (
            f"<b>Backup Account Error</b>\n\n"
            f"Account: <b>{esc(account_name)}</b> (<code>{account_id}</code>)\n"
            f"Reason: {esc(reason)}"
        )
        await self._dm_admins(dm_text, None)
