"""Worker-based backup mirroring service (workers copy from destination into clones)."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from pyrogram import Client, enums, errors

from bot.config import Config
from bot.db import Database, MongoUnreachableError, utcnow
from bot.services.clients import UserSessionPool, WorkerPool
from bot.services.promoter import PromoterService
from bot.ui.sender import send_ui
from bot.utils.flood import (
    DestinationRateLimiter,
    classify_telegram_error,
    format_rpc_error,
    pin_message_with_tracking,
    with_flood_wait,
)
from bot.utils.fonts import esc

log = logging.getLogger(__name__)


@dataclass(slots=True)
class MirrorResult:
    """Metadata for a clone mirror queued/completed for a destination batch."""

    account_id: int
    account_name: str
    channel_id: int
    msg_ids: list[int]
    error: str | None = None


class BackupService:
    """Queues and executes worker-based mirroring from destination channels into backup clones."""

    def __init__(
        self,
        db: Database,
        user_sessions: UserSessionPool,
        promoter: PromoterService,
        *,
        config: Config | None = None,
        worker_pool: WorkerPool | None = None,
        logger_service: Any | None = None,
        manager_client: Client | None = None,
    ) -> None:
        self.db = db
        self.user_sessions = user_sessions
        self.promoter = promoter
        self.config = config
        self.worker_pool = worker_pool
        self.logger_service = logger_service
        self.manager_client = manager_client

        self._bot_cooldowns: dict[int, datetime] = {}
        self._dest_limiter = DestinationRateLimiter(config.dest_rate_limit_seconds if config else 0.0)
        self._pin_limiter = DestinationRateLimiter(config.pin_rate_limit_seconds if config else 3.0)
        self._turn_ptr = 0
        self._running = False
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._wake_event = asyncio.Event()
        self._progress_event = asyncio.Event()
        self._process_lock = asyncio.Lock()

    def attach_worker_runtime(
        self,
        *,
        config: Config,
        worker_pool: WorkerPool,
        logger_service: Any,
        bot_cooldowns: dict[int, datetime],
        dest_limiter: DestinationRateLimiter,
        pin_limiter: DestinationRateLimiter,
        manager_client: Client | None = None,
    ) -> None:
        """Share WorkerEngine's cooldown map, limiters, and worker pool with BackupService."""
        self.config = config
        self.worker_pool = worker_pool
        self.logger_service = logger_service
        self._bot_cooldowns = bot_cooldowns
        self._dest_limiter = dest_limiter
        self._pin_limiter = pin_limiter
        if manager_client is not None:
            self.manager_client = manager_client

    async def start(self) -> None:
        """Reset stuck mirror items and start the background worker-mirroring loop."""
        await self.db.reset_stuck_mirror_items()
        self._stop_event.clear()
        self._running = True
        self._task = asyncio.create_task(self._mirror_loop(), name="backup_worker_mirror")
        self._wake_event.set()

    async def stop(self) -> None:
        """Stop the background worker-mirroring loop cleanly."""
        self._running = False
        self._stop_event.set()
        self._wake_event.set()
        self._progress_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def trigger_mirror(self, _account_id: int | None = None) -> None:
        """Wake the mirror runner after new mirror items are queued or an account is resumed."""
        self._wake_event.set()
        self._progress_event.set()

    async def enqueue_mirror_work(
        self,
        *,
        job: dict[str, Any],
        dest_id: int,
        dest_title: str,
        sent_msg_ids: list[int],
        text_flags: list[bool],
        chunk_id: Any,
        chunk_index: int,
    ) -> list[MirrorResult]:
        """Enqueue destination message IDs into mirror_queue for every unblocked clone."""
        if not sent_msg_ids:
            return []

        channel_doc = await self.db.get_channel(dest_id)
        if not channel_doc:
            return []
        clones: dict[str, int] = channel_doc.get("clones") or {}
        if not clones:
            return []
        blocked_map: dict[str, str] = channel_doc.get("mirror_blocked") or {}

        accounts = await self.db.list_accounts()
        acc_map = {int(a["user_id"]): a for a in accounts}

        items: list[dict[str, Any]] = []
        results: list[MirrorResult] = []
        for acc_id_str, clone_id_val in clones.items():
            account_id = int(acc_id_str)
            clone_id = int(clone_id_val)
            acc = acc_map.get(account_id)
            account_name = (acc.get("name") if acc else None) or str(account_id)

            if str(account_id) in blocked_map:
                results.append(
                    MirrorResult(
                        account_id=account_id,
                        account_name=account_name,
                        channel_id=clone_id,
                        msg_ids=[],
                        error=blocked_map[str(account_id)],
                    )
                )
                continue

            items.append(
                {
                    "job_id": job["job_id"],
                    "chunk_id": chunk_id,
                    "chunk_index": chunk_index,
                    "account_id": account_id,
                    "account_name": account_name,
                    "dest_id": int(dest_id),
                    "dest_title": dest_title,
                    "clone_id": clone_id,
                    "clone_title": dest_title,
                    "msg_ids": [int(m) for m in sent_msg_ids],
                    "text_flags": [bool(f) for f in text_flags],
                    "auto_pin": bool(job.get("auto_pin", False)),
                    "mode": str(job.get("mode") or "fast"),
                    "sender": str(job.get("sender") or "bots"),
                }
            )
            results.append(
                MirrorResult(
                    account_id=account_id,
                    account_name=account_name,
                    channel_id=clone_id,
                    msg_ids=[int(m) for m in sent_msg_ids],
                    error=None,
                )
            )

        if items:
            await self.db.enqueue_mirror_items(items)
            for it in items:
                aid = int(it["account_id"])
                acc = acc_map.get(aid)
                prog = await self.db.count_account_mirror_progress(aid)
                state = "paused" if (acc and acc.get("paused")) else "running"
                now_text = (
                    "Paused"
                    if state == "paused"
                    else f"Mirroring via workers to {it['clone_title']}: {prog['done_msgs']}/{prog['total_msgs']}"
                )
                await self.db.upsert_account_task(
                    aid,
                    "mirror",
                    state=state,
                    done=prog["done_msgs"],
                    total=prog["total_msgs"],
                    current_channel=str(it["clone_title"]),
                    now_text=now_text,
                )
            self.trigger_mirror()
        return results

    async def wait_for_job_mirrors(self, job_id: str) -> None:
        """Wait for unpaused/unblocked clone mirroring for job_id to finish."""
        if not self._running:
            while await self.process_mirror_once(job_id=job_id):
                pass
            return

        self.trigger_mirror()
        while self._running:
            if not await self.db.has_active_job_mirrors(job_id):
                return
            self._progress_event.clear()
            try:
                await asyncio.wait_for(self._progress_event.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                pass

    async def mirror_to_clones(
        self,
        dest_channel_id: int,
        sent_msg_ids: list[int],
    ) -> list[MirrorResult]:
        """Compatibility helper returning configured active clones when no job context exists."""
        if not sent_msg_ids:
            return []
        ch = await self.db.get_channel(dest_channel_id)
        if not ch or not ch.get("clones"):
            return []
        accounts = await self.db.list_accounts()
        acc_names = {int(a["user_id"]): (a.get("name") or str(a["user_id"])) for a in accounts}
        out: list[MirrorResult] = []
        for aid_str, cid in (ch.get("clones") or {}).items():
            aid = int(aid_str)
            out.append(
                MirrorResult(
                    account_id=aid,
                    account_name=acc_names.get(aid, str(aid)),
                    channel_id=int(cid),
                    msg_ids=[],
                )
            )
        return out

    async def _mirror_loop(self) -> None:
        while self._running:
            try:
                worked = await self.process_mirror_once()
                self._progress_event.set()
                if worked:
                    continue
                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                raise
            except MongoUnreachableError:
                await asyncio.sleep(5.0)
            except Exception as exc:
                log.exception("Unexpected error in worker mirror loop: %s", exc)
                await asyncio.sleep(3.0)

    async def _pick_ready_worker(self, mode: str) -> tuple[int, str, Client] | None:
        """Select an enabled worker bot respecting fast/ordered cooldowns."""
        if self.worker_pool is None:
            return None
        enabled = [
            b for b in await self.db.list_bots(enabled_only=True)
            if self.worker_pool.get_client(int(b["bot_id"])) is not None
        ]
        if not enabled:
            return None

        while True:
            now = utcnow()
            if mode == "ordered":
                idx = self._turn_ptr % len(enabled)
                b = enabled[idx]
                bid = int(b["bot_id"])
                client = self.worker_pool.get_client(bid)
                if client is None:
                    self._turn_ptr = (self._turn_ptr + 1) % len(enabled)
                    continue
                cd = self._bot_cooldowns.get(bid)
                if cd is not None:
                    if cd.tzinfo is None:
                        cd = cd.replace(tzinfo=timezone.utc)
                    rem = (cd - now).total_seconds()
                    if rem > 0:
                        try:
                            await asyncio.wait_for(self._stop_event.wait(), timeout=rem)
                            return None
                        except asyncio.TimeoutError:
                            pass
                self._turn_ptr = (self._turn_ptr + 1) % len(enabled)
                return bid, str(b.get("name") or f"Bot {bid}"), client

            # Fast mode: pick first worker whose cooldown elapsed; else wait shortest remaining cooldown
            min_wait: float | None = None
            for b in enabled:
                bid = int(b["bot_id"])
                client = self.worker_pool.get_client(bid)
                if client is None:
                    continue
                cd = self._bot_cooldowns.get(bid)
                if cd is None:
                    return bid, str(b.get("name") or f"Bot {bid}"), client
                if cd.tzinfo is None:
                    cd = cd.replace(tzinfo=timezone.utc)
                rem = (cd - now).total_seconds()
                if rem <= 0:
                    return bid, str(b.get("name") or f"Bot {bid}"), client
                min_wait = rem if min_wait is None else min(min_wait, rem)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=max(0.05, min_wait or 0.5))
                return None
            except asyncio.TimeoutError:
                pass
            if self._stop_event.is_set():
                return None

    async def process_mirror_once(
        self,
        *,
        account_id: int | None = None,
        job_id: str | None = None,
    ) -> bool:
        """Claim and execute one worker mirror batch (dest -> clone). Returns True if handled."""
        if self.worker_pool is None:
            return False
        async with self._process_lock:
            max_chunk = self.config.effective_worker_chunk_size if self.config else 10
            batch = await self.db.claim_next_mirror_batch(
                account_id=account_id,
                job_id=job_id,
                max_messages=max_chunk,
            )
            if not batch:
                return False

            item_ids = [it["_id"] for it in batch]
            first = batch[0]
            acc_id = int(first["account_id"])
            acc_name = str(first.get("account_name") or acc_id)
            dest_id = int(first["dest_id"])
            dest_title = str(first.get("dest_title") or dest_id)
            clone_id = int(first["clone_id"])
            clone_title = str(first.get("clone_title") or dest_title)
            mode = str(first.get("mode") or "fast")
            sender_tag = str(first.get("sender") or "bots")
            auto_pin = bool(first.get("auto_pin", False))

            # Check account pause right after claiming
            acc_doc = await self.db.get_account(acc_id)
            if acc_doc is not None and acc_doc.get("paused"):
                await self.db.release_mirror_items_pending(item_ids)
                return False

            enabled = [
                b for b in await self.db.list_bots(enabled_only=True)
                if self.worker_pool.get_client(int(b["bot_id"])) is not None
            ]
            if not enabled:
                await self.db.release_mirror_items_pending(item_ids, "No enabled worker bots")
                return False

            picked = await self._pick_ready_worker(mode)
            if picked is None:
                await self.db.release_mirror_items_pending(item_ids)
                return False
            bot_id, bot_name, worker_client = picked

            flat_msg_ids: list[int] = []
            flat_text_flags: list[bool] = []
            item_lengths: list[int] = []
            for it in batch:
                mids = [int(m) for m in (it.get("msg_ids") or [])]
                tflags = list(it.get("text_flags") or [False] * len(mids))
                if len(tflags) < len(mids):
                    tflags.extend([False] * (len(mids) - len(tflags)))
                flat_msg_ids.extend(mids)
                flat_text_flags.extend(tflags[: len(mids)])
                item_lengths.append(len(mids))

            if not flat_msg_ids:
                await self.db.complete_mirror_items(item_ids, [[] for _ in item_ids])
                return True

            await self._dest_limiter.wait(clone_id)

            copied_ids: list[int] = []
            try:
                copied = await with_flood_wait(
                    lambda: worker_client.forward_messages(
                        chat_id=clone_id,
                        from_chat_id=dest_id,
                        message_ids=flat_msg_ids,
                        hide_sender_name=True,
                    ),
                    method="forward_messages",
                    chat_id=clone_id,
                    bot_name=bot_name,
                )
                sent_list = copied if isinstance(copied, list) else ([copied] if copied else [])
                copied_ids = [int(m.id) for m in sent_list if m is not None]
            except Exception as exc:
                classified = classify_telegram_error(exc, channel_name=clone_title)
                if classified.is_mirror_blocked:
                    await self.db.mark_mirror_items_blocked(acc_id, dest_id, classified.user_message)
                    await self.db.upsert_account_task(
                        acc_id,
                        "mirror",
                        state="error",
                        error_id=classified.error_id,
                        error_text=classified.user_message,
                        now_text=classified.user_message,
                        resumable=True,
                    )
                    await self._notify_mirror_error(acc_id, acc_name, classified.user_message)
                    return True

                if classified.is_access_lost:
                    # Try other enabled worker bots before declaring access lost in clone
                    recovered = False
                    for alt_b in enabled:
                        alt_id = int(alt_b["bot_id"])
                        if alt_id == bot_id:
                            continue
                        alt_client = self.worker_pool.get_client(alt_id)
                        alt_name = str(alt_b.get("name") or f"Bot {alt_id}")
                        if alt_client is None:
                            continue
                        try:
                            alt_copied = await with_flood_wait(
                                lambda c=alt_client: c.forward_messages(
                                    chat_id=clone_id,
                                    from_chat_id=dest_id,
                                    message_ids=flat_msg_ids,
                                    hide_sender_name=True,
                                ),
                                method="forward_messages",
                                chat_id=clone_id,
                                bot_name=alt_name,
                            )
                            sent_list = alt_copied if isinstance(alt_copied, list) else ([alt_copied] if alt_copied else [])
                            copied_ids = [int(m.id) for m in sent_list if m is not None]
                            worker_client = alt_client
                            bot_id = alt_id
                            bot_name = alt_name
                            recovered = True
                            break
                        except Exception:
                            continue

                    if not recovered:
                        lost_msg = f"Lost access to {clone_title}."
                        await self.db.mark_mirror_items_error(item_ids, lost_msg)
                        await self.db.upsert_account_task(
                            acc_id,
                            "mirror",
                            state="error",
                            error_id=classified.error_id,
                            error_text=lost_msg,
                            now_text=lost_msg,
                            resumable=True,
                        )
                        await self._notify_mirror_error(acc_id, acc_name, lost_msg)
                        return True
                else:
                    await self.db.mark_mirror_items_error(item_ids, format_rpc_error(exc))
                    return True

            # Record worker cooldown (10 msgs per bot per 60s)
            cd_secs = self.config.effective_worker_cooldown if self.config else 60
            self._bot_cooldowns[bot_id] = utcnow() + timedelta(seconds=cd_secs)

            # Auto-pin text messages in clone channel via the same worker bot that copied them
            pin_ok = 0
            pin_failed = 0
            pin_error: str | None = None
            if auto_pin and len(copied_ids) == len(flat_text_flags):
                for cid_msg, is_txt in zip(copied_ids, flat_text_flags):
                    if not is_txt:
                        continue
                    ok_p, err_p = await pin_message_with_tracking(
                        worker_client,
                        clone_id,
                        cid_msg,
                        pin_limiter=self._pin_limiter,
                        actor_name=bot_name,
                    )
                    if ok_p:
                        pin_ok += 1
                    else:
                        pin_failed += 1
                        if err_p and not pin_error:
                            pin_error = err_p

            # Partition copied_ids back per queued item in exact order
            per_item_cids: list[list[int]] = []
            cursor = 0
            for ln in item_lengths:
                per_item_cids.append(copied_ids[cursor : cursor + ln])
                cursor += ln
            await self.db.complete_mirror_items(
                item_ids,
                per_item_cids,
                pin_ok=pin_ok,
                pin_failed=pin_failed,
                pin_error=pin_error,
            )

            prog = await self.db.count_account_mirror_progress(acc_id)
            if prog["has_active"]:
                now_text = f"Mirroring via workers to {clone_title}: {prog['done_msgs']}/{prog['total_msgs']}"
                st = "running"
            elif prog["blocked_reason"]:
                now_text = prog["blocked_reason"]
                st = "error"
            elif prog["error_reason"]:
                now_text = prog["error_reason"]
                st = "error"
            else:
                now_text = "Idle: all caught up"
                st = "idle"
            await self.db.upsert_account_task(
                acc_id,
                "mirror",
                state=st,
                done=prog["done_msgs"],
                total=prog["total_msgs"],
                current_channel="" if st == "idle" else clone_title,
                now_text=now_text,
            )

            if self.logger_service is not None:
                sender_label = "Userbot" if sender_tag == "userbot" else "Bots"
                pin_part = ""
                if pin_ok > 0 or pin_failed > 0:
                    pin_part = f" | Pinned {pin_ok}, failed {pin_failed}"
                    if pin_failed > 0 and pin_error:
                        pin_part += f" ({esc(pin_error)})"
                line = (
                    f"[{sender_label}] {esc(bot_name)} - Mirrored from {esc(dest_title)} <code>{dest_id}</code> "
                    f"- {len(copied_ids)} successful in {esc(acc_name)} clone <code>{clone_id}</code>{pin_part}"
                )
                await self.logger_service.log_audit(line)

            return True

    async def _notify_mirror_error(self, account_id: int, account_name: str, reason: str) -> None:
        if self.logger_service is not None:
            try:
                await self.logger_service.log_audit(
                    f"Mirror error - {esc(account_name)} (<code>{account_id}</code>): {esc(reason)}"
                )
            except Exception:
                pass
        if self.manager_client is not None:
            dm_text = (
                f"<b>Backup Mirror Error</b>\n\n"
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


async def reupload_downloaded_media(
    client: Any,
    chat_id: int,
    orig_msg: Any,
    file_path: str,
    caption_override: str | None = None,
    *,
    actor_name: str = "-",
) -> Any:
    """Re-upload a downloaded media file preserving type, metadata, and caption rules."""
    if caption_override is not None:
        caption = caption_override
        parse_mode = enums.ParseMode.HTML
        entities = None
    else:
        caption = orig_msg.caption or ""
        parse_mode = None
        entities = orig_msg.caption_entities

    if orig_msg.photo:
        return await with_flood_wait(
            lambda: client.send_photo(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
            ),
            method="send_photo",
            chat_id=chat_id,
            bot_name=actor_name,
        )
    if orig_msg.video:
        return await with_flood_wait(
            lambda: client.send_video(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
                duration=orig_msg.video.duration or 0,
                width=orig_msg.video.width or 0,
                height=orig_msg.video.height or 0,
                supports_streaming=True,
            ),
            method="send_video",
            chat_id=chat_id,
            bot_name=actor_name,
        )
    if orig_msg.audio:
        return await with_flood_wait(
            lambda: client.send_audio(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
                duration=orig_msg.audio.duration or 0,
                performer=orig_msg.audio.performer or "",
                title=orig_msg.audio.title or "",
            ),
            method="send_audio",
            chat_id=chat_id,
            bot_name=actor_name,
        )
    if orig_msg.voice:
        return await with_flood_wait(
            lambda: client.send_voice(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
            ),
            method="send_voice",
            chat_id=chat_id,
            bot_name=actor_name,
        )
    if orig_msg.animation:
        return await with_flood_wait(
            lambda: client.send_animation(
                chat_id,
                file_path,
                caption=caption,
                parse_mode=parse_mode,
                caption_entities=entities,
            ),
            method="send_animation",
            chat_id=chat_id,
            bot_name=actor_name,
        )
    if orig_msg.video_note:
        return await with_flood_wait(
            lambda: client.send_video_note(chat_id, file_path),
            method="send_video_note",
            chat_id=chat_id,
            bot_name=actor_name,
        )
    if orig_msg.sticker:
        return await with_flood_wait(
            lambda: client.send_sticker(chat_id, file_path),
            method="send_sticker",
            chat_id=chat_id,
            bot_name=actor_name,
        )
    return await with_flood_wait(
        lambda: client.send_document(
            chat_id,
            file_path,
            caption=caption,
            parse_mode=parse_mode,
            caption_entities=entities,
        ),
        method="send_document",
        chat_id=chat_id,
        bot_name=actor_name,
    )
