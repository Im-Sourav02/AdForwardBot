"""Forward job orchestrator, crash recovery, and completion notification."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from pyrogram import Client, errors
from pyrogram.enums import ButtonStyle
from pyrogram.types import InlineKeyboardMarkup

from bot.config import Config
from bot.db import Database, MongoUnreachableError, utcnow
from bot.services.clients import UserSessionPool, WorkerPool, resolve_channel_safely
from bot.services.workers import WorkerEngine
from bot.ui.buttons import btn
from bot.ui.menus import completion_delete_menu
from bot.ui.sender import send_ui
from bot.utils.flood import format_rpc_error, with_flood_wait
from bot.utils.fonts import esc

log = logging.getLogger(__name__)


def format_duration(seconds: float) -> str:
    """Format elapsed seconds into a compact human-readable duration."""
    secs = max(0, int(round(seconds)))
    hours, rem = divmod(secs, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours}h {minutes}m {secs}s"
    if minutes > 0:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


def estimate_job_eta_seconds(
    *,
    msg_count: int,
    dest_count: int,
    sender: str,
    config: Config,
    worker_count: int = 1,
    is_restricted: bool = False,
) -> float:
    """Compute estimated forwarding time from (message count x destinations) / send rate."""
    m_cnt = max(1, int(msg_count))
    d_cnt = max(1, int(dest_count))
    total_copies = m_cnt * d_cnt
    if sender == "userbot" or is_restricted:
        if is_restricted:
            rate = max(1.0, float(config.userbot_restricted_per_min)) / 60.0
            return float(total_copies) / rate
        interval = max(1.0, float(config.userbot_plain_interval))
        return float(total_copies) * interval
    per_lane = max(0.2, float(config.lane_start_rate))
    active_lanes = min(d_cnt, max(1, int(worker_count)))
    total_rate = min(float(config.lane_global_rate), active_lanes * per_lane)
    return float(total_copies) / max(1e-6, total_rate)


class ForwarderService:
    """Starts, resumes, monitors, and completes forwarding jobs."""

    def __init__(
        self,
        config: Config,
        db: Database,
        manager_client: Client,
        worker_pool: WorkerPool,
        user_sessions: UserSessionPool,
        engine: WorkerEngine,
    ) -> None:
        self.config = config
        self.db = db
        self.manager_client = manager_client
        self.worker_pool = worker_pool
        self.user_sessions = user_sessions
        self.engine = engine
        self._active_tasks: dict[str, asyncio.Task[None]] = {}
        self._task_slots: dict[str, str] = {}
        self._lock = asyncio.Lock()
        self._scheduler_lock = asyncio.Lock()
        self._stopping = False
        self._db_paused_jobs: dict[str, dict[str, Any]] = {}
        self._health_task: asyncio.Task[None] | None = None
        self._db_health_interval_seconds: float = 15.0

    async def inspect_source_details(
        self,
        chat_ref: int | str,
        *,
        sender: str = "bots",
        account_id: int | None = None,
    ) -> tuple[int, str, str, bool, bool]:
        """Resolve source channel, title, username, restricted flag, and user_reader flag."""
        chat = None
        use_user_reader = False

        if sender == "userbot" and account_id is not None:
            ub_client = self.user_sessions.get_session(int(account_id))
            if ub_client is not None:
                try:
                    chat = await resolve_channel_safely(ub_client, chat_ref)
                    use_user_reader = True
                except Exception:
                    chat = None

        if chat is None and sender != "userbot":
            try:
                chat = await resolve_channel_safely(self.manager_client, chat_ref)
            except Exception:
                pass

            if chat is None:
                for bid in self.worker_pool.list_client_ids():
                    wclient = self.worker_pool.get_client(bid)
                    if wclient is None:
                        continue
                    try:
                        chat = await resolve_channel_safely(wclient, chat_ref)
                        break
                    except Exception:
                        continue

            if chat is None:
                found = await self.user_sessions.find_session_for_chat(chat_ref)
                if found is not None:
                    _, chat = found
                    use_user_reader = True

        if chat is None:
            raise ValueError(
                "Cannot access source channel with the selected sender. Ensure it is added to the source channel."
            )

        is_restricted = bool(getattr(chat, "has_protected_content", False))
        source_id = int(chat.id)
        source_username = getattr(chat, "username", None) or ""
        source_title = getattr(chat, "title", None) or source_username or str(source_id)

        if not is_restricted and not use_user_reader:
            enabled_bots = await self.db.list_bots(enabled_only=True)
            for b in enabled_bots:
                wclient = self.worker_pool.get_client(int(b["bot_id"]))
                if wclient is None:
                    continue
                try:
                    await resolve_channel_safely(wclient, source_id)
                    use_user_reader = False
                    break
                except (errors.ChannelPrivate, errors.ChannelInvalid, errors.PeerIdInvalid, errors.ChatAdminRequired):
                    use_user_reader = True
                except Exception:
                    continue

        return source_id, source_title, source_username, is_restricted, use_user_reader

    async def inspect_source(self, chat_ref: int | str) -> tuple[int, str, bool, bool]:
        """Resolve source channel, title, restricted status, and whether workers can read it."""
        sid, title, _uname, is_res, user_reader = await self.inspect_source_details(chat_ref)
        return sid, title, is_res, user_reader

    @staticmethod
    def build_started_message(job: dict[str, Any]) -> tuple[str, InlineKeyboardMarkup]:
        """Build the 'Forward Job Started' text and [Cancel] (DANGER) markup."""
        sender = str(job.get("sender") or "bots")
        acc_name = str(job.get("account_name") or "").strip()
        if sender == "userbot":
            sender_label = f"Userbot ({esc(acc_name)})" if acc_name else "Userbot"
        else:
            sender_label = "Bots"
        eta_val = job.get("eta_seconds")
        eta_line = f"\nEstimated time: <code>~{esc(format_duration(float(eta_val)))}</code>" if eta_val is not None else ""
        mode_line = (
            ""
            if sender == "userbot"
            else f"\nMode: <b>{esc(str(job.get('mode', 'fast')).title())}</b>"
        )
        fallback_note = ""
        if job.get("is_restricted") and sender != "userbot":
            fallback_note = "\nRestricted source: running sequentially via user session."
        elif job.get("use_user_reader") and sender != "userbot":
            fallback_note = "\nNote: workers cannot read private source; running via user session."
        text = (
            f"<b>Forward Job Started</b>\n\n"
            f"Job ID: <code>{job['job_id']}</code>\n"
            f"Sender: <b>{sender_label}</b>\n"
            f"Source: <b>{esc(job.get('source_title') or job['source'])}</b>\n"
            f"Range: <code>{job['first_id']}</code> - <code>{job['last_id']}</code>\n"
            f"Chunks: <code>{job['total_chunks']}</code>"
            f"{mode_line}"
            f"{eta_line}"
            f"{fallback_note}"
        )
        markup = InlineKeyboardMarkup(
            [[btn("Cancel", f"fw_cancel:{job['job_id']}", style=ButtonStyle.DANGER)]]
        )
        return text, markup

    async def get_overlap_warning(self, destinations: list[int], *, exclude_job_id: str | None = None) -> str | None:
        """Return a one-time warning if another running job targets any of these destinations."""
        overlap_ids = await self.db.find_running_dest_overlap(destinations, exclude_job_id=exclude_job_id)
        if not overlap_ids:
            return None
        ch_docs = await self.db.get_channels_by_ids(overlap_ids)
        ch_map = {int(c["channel_id"]): (c.get("title") or str(c["channel_id"])) for c in ch_docs}
        names = ", ".join(esc(ch_map.get(cid, str(cid))) for cid in overlap_ids)
        return (
            f"Note: Another running job also targets {names}; messages in shared destinations may interleave."
        )

    async def enqueue_or_start_job(
        self,
        *,
        owner_id: int,
        source: int,
        source_title: str,
        source_username: str = "",
        first_id: int,
        last_id: int,
        destinations: list[int],
        mode: str,
        is_restricted: bool,
        use_user_reader: bool,
        completion_chat_id: int,
        sender: str = "bots",
        account_id: int | None = None,
        account_name: str = "",
    ) -> tuple[dict[str, Any], bool]:
        """Start immediately if THIS sender slot is free; otherwise add to that slot's queue.

        Returns (job_doc, started_now).
        """
        async with self._scheduler_lock:
            slot = self.db.derive_job_slot(sender, account_id)
            running = await self.db.get_running_job_for_slot(slot)
            has_active_task = any(
                (not t.done()) and (self._task_slots.get(jid) == slot)
                for jid, t in self._active_tasks.items()
            )
            should_queue = running is not None or has_active_task
            settings = await self.db.get_settings()
            chunk_sz = 1 if (sender == "userbot" or is_restricted) else self.config.effective_worker_chunk_size
            enabled_bots = await self.db.list_bots(enabled_only=True)
            eta_seconds = estimate_job_eta_seconds(
                msg_count=abs(last_id - first_id) + 1,
                dest_count=len(destinations),
                sender=sender,
                config=self.config,
                worker_count=max(1, len(enabled_bots)),
                is_restricted=is_restricted,
            )
            job = await self.db.create_job_with_chunks(
                owner_id=owner_id,
                source=source,
                source_title=source_title,
                source_username=source_username,
                first_id=first_id,
                last_id=last_id,
                destinations=destinations,
                mode=mode,
                caption=settings.get("caption"),
                auto_pin=bool(settings.get("auto_pin", False)),
                is_restricted=is_restricted,
                chunk_size=chunk_sz,
                completion_chat_id=completion_chat_id,
                use_user_reader=use_user_reader,
                status="queued" if should_queue else "running",
                sender=sender,
                account_id=account_id,
                account_name=account_name,
                slot=slot,
                eta_seconds=eta_seconds,
            )
            if not should_queue:
                await self.launch_job(job["job_id"])
                return job, True
            return job, False

    async def start_new_job(
        self,
        *,
        owner_id: int,
        source: int,
        source_title: str,
        first_id: int,
        last_id: int,
        destinations: list[int],
        mode: str,
        is_restricted: bool,
        use_user_reader: bool,
        completion_chat_id: int,
    ) -> dict[str, Any]:
        """Persist a new job + chunks and launch its async execution task."""
        settings = await self.db.get_settings()
        job = await self.db.create_job_with_chunks(
            owner_id=owner_id,
            source=source,
            source_title=source_title,
            first_id=first_id,
            last_id=last_id,
            destinations=destinations,
            mode=mode,
            caption=settings.get("caption"),
            auto_pin=bool(settings.get("auto_pin", False)),
            is_restricted=is_restricted,
            chunk_size=self.config.chunk_size,
            completion_chat_id=completion_chat_id,
            use_user_reader=use_user_reader,
        )
        await self.launch_job(job["job_id"])
        return job

    async def resume_unfinished_jobs(self) -> int:
        """Recover running jobs across all slots after restart, and start queued jobs in free slots."""
        self._stopping = False
        if self._health_task is None or self._health_task.done():
            self._health_task = asyncio.create_task(self._db_health_loop(), name="db_health_monitor")

        # Auto-requeue any jobs that were paused due to db_unreachable before restart
        await self.resume_db_paused_jobs()

        running_jobs = await self.db.list_running_jobs()
        resumed = 0
        for job in running_jobs:
            job_id = job["job_id"]
            slot = job.get("slot") or self.db.derive_job_slot(job.get("sender", "bots"), job.get("account_id"))
            reset_count = await self.db.reset_inflight_chunks_for_recovery(job_id)
            log.info("Recovering job %s on slot %s (reset %s in-progress chunks to pending)", job_id, slot, reset_count)
            await self.launch_job(job_id, slot=slot)
            resumed += 1

        started_free = await self.schedule_next_queued_job(slot=None)
        if started_free is not None:
            resumed += 1
        return resumed

    async def pause_job(self, job_id: str) -> dict[str, Any] | None:
        """Pause a running or queued job (running stops after its current chunk and frees the slot)."""
        existing = await self.db.get_job(job_id)
        if existing is None or existing.get("status") not in ("running", "queued"):
            return None
        was_running = existing.get("status") == "running"
        paused = await self.db.pause_job(job_id, reason="user")
        if paused is None:
            return None
        self.engine.notify_job_status(job_id, "paused")
        if was_running:
            async with self._lock:
                task = self._active_tasks.get(job_id)
            if task is not None and not task.done():
                try:
                    await task
                except Exception:
                    pass
        return await self.db.get_job(job_id) or paused

    async def resume_job(self, job_id: str) -> tuple[dict[str, Any] | None, bool]:
        """Put a paused job back into its slot's queue at its original position and start if free.

        Returns (job_doc, started_now).
        """
        resumed = await self.db.resume_paused_job(job_id)
        if resumed is None:
            return None, False
        slot = resumed.get("slot") or self.db.derive_job_slot(resumed.get("sender", "bots"), resumed.get("account_id"))
        started = await self.schedule_next_queued_job(slot=slot)
        fresh = await self.db.get_job(job_id) or resumed
        started_now = bool(started is not None and started.get("job_id") == job_id)
        return fresh, started_now

    async def delete_queue_job(
        self,
        job_id: str,
        actor_label: str,
    ) -> tuple[str, dict[str, Any] | None, int, int, bool]:
        """Delete a running, queued, or paused job from the Queue detail screen.

        Returns (outcome_kind, job_doc, forwarded, expected, has_failures) where outcome_kind is:
        - 'not_found'
        - 'removed' (queued or paused with 0 forwarded messages)
        - 'cancelled' (running or paused with forwarded progress -> show Delete Selection menu)
        """
        job = await self.db.get_job(job_id)
        if job is None:
            return "not_found", None, 0, 0, False

        status = job.get("status")
        if status == "running":
            fresh, forwarded, expected, has_failures = await self.cancel_running_job(job_id, actor_label)
            return "cancelled", fresh, forwarded, expected, has_failures

        if status == "paused":
            forwarded_count = await self.db.count_job_forwarded_messages(job_id)
            if forwarded_count > 0:
                fresh, forwarded, expected, has_failures = await self.cancel_running_job(job_id, actor_label)
                return "cancelled", fresh, forwarded, expected, has_failures

        await self.db.delete_job_details(job_id)
        slot = job.get("slot") or self.db.derive_job_slot(job.get("sender", "bots"), job.get("account_id"))
        await self.db.recompute_queue_positions(slot)
        return "removed", None, 0, 0, False

    async def resume_db_paused_jobs(self) -> int:
        """Auto-resume jobs paused due to db_unreachable once MongoDB responds again."""
        resumed = 0
        # First persist any in-memory tracked jobs whose DB pause write failed during outage
        for jid, meta in list(self._db_paused_jobs.items()):
            try:
                cur = await self.db.get_job(jid)
                if cur is not None and cur.get("status") == "running":
                    await self.db.pause_job(jid, reason="db_unreachable")
            except Exception:
                return 0

        try:
            db_paused = await self.db.list_db_paused_jobs()
        except Exception:
            return 0

        for job in db_paused:
            jid = job["job_id"]
            self._db_paused_jobs.pop(jid, None)
            await self.db.resume_paused_job(jid)
            resumed += 1
            try:
                await send_ui(
                    self.manager_client,
                    int(job.get("completion_chat_id") or job["owner_id"]),
                    f"<b>Database Reconnected</b>\n\nResuming paused job <code>{jid}</code>.",
                )
            except Exception:
                pass
        if resumed > 0:
            await self.schedule_next_queued_job()
        return resumed

    async def _db_health_loop(self) -> None:
        """Periodic MongoDB ping loop to auto-resume db_unreachable paused jobs."""
        while not self._stopping:
            try:
                await asyncio.sleep(self._db_health_interval_seconds)
                if self._stopping:
                    return
                has_mem_paused = bool(self._db_paused_jobs)
                if not has_mem_paused:
                    try:
                        db_paused = await self.db.list_db_paused_jobs()
                        if not db_paused:
                            continue
                    except Exception:
                        continue
                await self.db.ping()
                await self.resume_db_paused_jobs()
            except asyncio.CancelledError:
                return
            except Exception:
                continue

    async def launch_job(self, job_id: str, *, slot: str | None = None) -> None:
        """Spawn the background task for job_id if not already active."""
        resolved_slot = slot
        if resolved_slot is None:
            j = await self.db.get_job(job_id)
            if j is not None:
                resolved_slot = j.get("slot") or self.db.derive_job_slot(j.get("sender", "bots"), j.get("account_id"))
        async with self._lock:
            existing = self._active_tasks.get(job_id)
            if existing is not None and not existing.done():
                return
            if resolved_slot is not None:
                self._task_slots[job_id] = resolved_slot
            task = asyncio.create_task(self._run_and_notify(job_id), name=f"forward_job_{job_id}")
            self._active_tasks[job_id] = task

    async def cancel_running_job(
        self,
        job_id: str,
        actor_label: str,
    ) -> tuple[dict[str, Any] | None, int, int, bool]:
        """Cancel a running job, wait for current chunk to finish, log audit, and return stats.

        Returns (job_doc, forwarded_count, expected_count, has_failures).
        """
        job = await self.db.cancel_job(job_id)
        if job is None:
            return None, 0, 0, False

        task = None
        async with self._lock:
            task = self._active_tasks.get(job_id)
        if task is not None and not task.done():
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

        fresh = await self.db.get_job(job_id) or job
        chunks = await self.db.get_job_chunks(job_id)
        forwarded = 0
        has_failures = False
        for ch in chunks:
            if ch.get("status") == "failed" or ch.get("failed_msg_ids"):
                has_failures = True
            for s in ch.get("sent") or []:
                forwarded += len(s.get("msg_ids") or [])

        msg_span = abs(int(fresh["last_id"]) - int(fresh["first_id"])) + 1
        expected = msg_span * max(1, len(fresh.get("destinations") or []))

        src_title = fresh.get("source_title") or str(fresh["source"])
        await self.engine.logger_service.log_audit(
            f"Forward cancelled: {esc(src_title)} ({job_id}) - "
            f"{forwarded} of {expected} forwarded by {esc(actor_label)}"
        )
        return fresh, forwarded, expected, has_failures

    async def schedule_next_queued_job(self, slot: str | None = None) -> dict[str, Any] | None:
        """Start the oldest queued job in `slot`, or start queued jobs across all free slots if None."""
        async with self._scheduler_lock:
            if self._stopping:
                return None
            if slot is not None:
                next_job = await self.db.claim_next_queued_job(slot=slot)
                claimed_jobs = [next_job] if next_job is not None else []
            else:
                claimed_jobs = await self.db.claim_all_ready_queued_jobs()

            for next_job in claimed_jobs:
                j_slot = next_job.get("slot") or self.db.derive_job_slot(
                    next_job.get("sender", "bots"),
                    next_job.get("account_id"),
                )
                chat_id = int(next_job.get("completion_chat_id") or next_job["owner_id"])
                text, markup = self.build_started_message(next_job)
                try:
                    sent_msg = await send_ui(
                        self.manager_client,
                        chat_id,
                        f"<b>Queued Job Starting Now</b>\n\n{text}",
                        reply_markup=markup,
                    )
                    await self.db.set_job_start_message(next_job["job_id"], chat_id, int(sent_msg.id))
                except Exception as exc:
                    log.warning("Failed sending queued job start notice for %s: %s", next_job["job_id"], exc)
                await self.launch_job(next_job["job_id"], slot=j_slot)
            return claimed_jobs[0] if claimed_jobs else None

    async def stop_all(self) -> None:
        """Cancel in-memory job runner tasks cleanly on shutdown (leaving Mongo state resumable)."""
        self._stopping = True
        if self._health_task is not None and not self._health_task.done():
            self._health_task.cancel()
            try:
                await self._health_task
            except asyncio.CancelledError:
                pass
        async with self._lock:
            tasks = list(self._active_tasks.values())
            self._active_tasks.clear()
        for t in tasks:
            if not t.done():
                t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self.engine.stop_lane_pool()

    async def _clear_start_cancel_button(self, job: dict[str, Any]) -> None:
        """Remove the Cancel button from the 'Forward Job Started' message once done."""
        chat_id = job.get("start_chat_id")
        msg_id = job.get("start_msg_id")
        if not chat_id or not msg_id:
            return
        try:
            await with_flood_wait(
                lambda: self.manager_client.edit_message_reply_markup(
                    chat_id=int(chat_id),
                    message_id=int(msg_id),
                    reply_markup=None,
                )
            )
        except Exception:
            pass

    async def _run_and_notify(self, job_id: str) -> None:
        try:
            settings = await self.db.get_settings()
            await self.db.set_job_auto_pin(job_id, bool(settings.get("auto_pin", False)))
            finished_job = await self.engine.run_job(job_id)
            if finished_job is None:
                return
            status = finished_job.get("status")
            if status == "paused":
                await self._clear_start_cancel_button(finished_job)
            elif status != "cancelled":
                await self._clear_start_cancel_button(finished_job)
                await self.send_completion_summary(finished_job)
        except asyncio.CancelledError:
            raise
        except MongoUnreachableError as exc:
            log.error("Job %s paused due to MongoDB outage: %s", job_id, exc)
            self._db_paused_jobs[job_id] = {"job_id": job_id}
            job = None
            try:
                job = await self.db.pause_job(job_id, reason="db_unreachable")
            except Exception:
                pass
            if job is not None:
                try:
                    await send_ui(
                        self.manager_client,
                        int(job.get("completion_chat_id") or job["owner_id"]),
                        f"<b>Job Paused (Database Unreachable)</b>\n\n"
                        f"Job <code>{job_id}</code> was paused (<code>db_unreachable</code>) "
                        "and will auto-resume when MongoDB reconnects.",
                    )
                except Exception:
                    pass
        except Exception as exc:
            log.exception("Job %s crashed unexpectedly: %s", job_id, exc)
            try:
                job = await self.db.get_job(job_id)
            except Exception:
                job = None
            if job is not None:
                try:
                    await send_ui(
                        self.manager_client,
                        int(job.get("completion_chat_id") or job["owner_id"]),
                        f"<b>Forward Job Error</b>\n\nJob <code>{job_id}</code> failed: {format_rpc_error(exc)}",
                    )
                except Exception:
                    pass
        finally:
            async with self._lock:
                self._active_tasks.pop(job_id, None)
                finished_slot = self._task_slots.pop(job_id, None)
            if not self._stopping and job_id not in self._db_paused_jobs:
                try:
                    await self.schedule_next_queued_job(slot=finished_slot)
                except MongoUnreachableError:
                    pass

    async def send_completion_summary(self, job: dict[str, Any]) -> None:
        """Send the batch completion summary and Delete Menu to the caller."""
        job_id = job["job_id"]
        chunks = await self.db.get_job_chunks(job_id)
        total_sent = 0
        total_failed = 0
        total_pin_ok = 0
        total_pin_failed = 0
        first_pin_error: str | None = None
        has_failures = False

        for ch in chunks:
            if ch.get("status") == "failed":
                has_failures = True
            failed_ids = ch.get("failed_msg_ids") or []
            if failed_ids:
                has_failures = True
                total_failed += len(failed_ids) * max(1, len(job.get("destinations") or []))
            elif ch.get("status") == "failed":
                total_failed += len(ch.get("msg_ids") or []) * max(1, len(job.get("destinations") or []))

            for s in ch.get("sent") or []:
                total_sent += len(s.get("msg_ids") or [])
            total_pin_ok += int(ch.get("pin_ok") or 0)
            total_pin_failed += int(ch.get("pin_failed") or 0)
            if ch.get("pin_error") and not first_pin_error:
                first_pin_error = str(ch["pin_error"])

        dest_docs = await self.db.get_channels_by_ids(list(job.get("destinations") or []))
        dest_titles = [d.get("title") or str(d["channel_id"]) for d in dest_docs]

        started_at = job.get("started_at")
        finished_at = job.get("finished_at") or utcnow()
        if started_at is not None:
            if started_at.tzinfo is None:
                from datetime import timezone
                started_at = started_at.replace(tzinfo=timezone.utc)
            if finished_at.tzinfo is None:
                from datetime import timezone
                finished_at = finished_at.replace(tzinfo=timezone.utc)
            elapsed = (finished_at - started_at).total_seconds()
        else:
            elapsed = 0.0

        text, markup = completion_delete_menu(
            job=job,
            dest_titles=dest_titles,
            total_sent=total_sent,
            total_failed=total_failed,
            elapsed_text=format_duration(elapsed),
            has_failures=has_failures,
            pin_ok=total_pin_ok,
            pin_failed=total_pin_failed,
            pin_error=first_pin_error,
        )
        chat_id = int(job.get("completion_chat_id") or job["owner_id"])
        sent_msg = await send_ui(self.manager_client, chat_id, text, reply_markup=markup)
        await self.db.set_job_completion_message(job_id, chat_id, int(sent_msg.id))
