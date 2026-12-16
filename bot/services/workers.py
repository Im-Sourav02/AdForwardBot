"""Worker distribution engine supporting adaptive lanes, clone cursor sync, and userbot rates."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pyrogram import Client, enums, errors
from pyrogram.types import (
    InputMediaAudio,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    LinkPreviewOptions,
)

from bot.config import Config
from bot.db import Database, MongoUnreachableError, utcnow
from bot.services.backup import BackupService, reupload_downloaded_media
from bot.services.clients import UserSessionPool, WorkerPool, resolve_channel_safely
from bot.services.logger import LogService, format_chunk_log_line
from bot.services.rate_control import (
    GlobalTokenBucket,
    LaneCoolingDown,
    LaneDemand,
    LaneRateLimiter,
    PinManager,
    UserbotAccountLimiter,
    compute_lane_assignments,
)
from bot.utils.flood import (
    DestinationRateLimiter,
    extract_wait_seconds,
    format_rpc_error,
    pin_message_with_tracking,
    with_flood_wait,
)

if TYPE_CHECKING:
    from bot.services.clone_sync import CloneSyncService

log = logging.getLogger(__name__)


class RestrictedSourceDetected(Exception):
    """Raised when a source message/channel forbids forwarding and needs user-session re-upload."""


class WorkerSourceAccessError(Exception):
    """Raised when worker bots cannot read a private source channel."""


class ChunkLeaseLost(Exception):
    """Raised when a fenced lease ownership check on a chunk/lane_chunk fails."""


@dataclass(slots=True)
class DestCopyOutcome:
    """Outcome of copying one userbot/sequential unit to a single destination channel."""

    dest_id: int
    dest_title: str
    sent_msg_ids: list[int]
    success_count: int
    failed_count: int
    failed_source_ids: list[int]
    error_reason: str | None
    mirrored_accounts: list[str]
    clone_records: list[dict[str, Any]]
    pin_ok: int = 0
    pin_failed: int = 0
    pin_error: str | None = None


def _is_captionable_media(msg: Any) -> bool:
    """Return True if this media type accepts a caption on Telegram."""
    return bool(
        getattr(msg, "photo", None)
        or getattr(msg, "video", None)
        or getattr(msg, "document", None)
        or getattr(msg, "audio", None)
        or getattr(msg, "animation", None)
        or getattr(msg, "voice", None)
    )


def _to_input_media(msg: Any, caption: str = "", parse_mode: enums.ParseMode | None = None) -> Any | None:
    """Convert a fetched Kurigram Message into an InputMedia object using its cached file_id."""
    if getattr(msg, "photo", None):
        return InputMediaPhoto(
            media=msg.photo.file_id,
            caption=caption,
            parse_mode=parse_mode,
            has_spoiler=getattr(msg, "has_media_spoiler", None),
        )
    if getattr(msg, "video", None):
        return InputMediaVideo(
            media=msg.video.file_id,
            caption=caption,
            parse_mode=parse_mode,
            width=msg.video.width or 0,
            height=msg.video.height or 0,
            duration=msg.video.duration or 0,
            supports_streaming=True,
            has_spoiler=getattr(msg, "has_media_spoiler", None),
        )
    if getattr(msg, "audio", None):
        return InputMediaAudio(
            media=msg.audio.file_id,
            caption=caption,
            parse_mode=parse_mode,
            duration=msg.audio.duration or 0,
            performer=msg.audio.performer or "",
            title=msg.audio.title or "",
        )
    if getattr(msg, "document", None):
        return InputMediaDocument(
            media=msg.document.file_id,
            caption=caption,
            parse_mode=parse_mode,
        )
    return None


def _group_messages_for_copy(messages: list[Any]) -> list[list[Any]]:
    """Group consecutive messages sharing a non-None media_group_id so albums copy as a unit."""
    groups: list[list[Any]] = []
    for msg in messages:
        mg_id = getattr(msg, "media_group_id", None)
        if mg_id is not None and groups and getattr(groups[-1][0], "media_group_id", None) == mg_id:
            groups[-1].append(msg)
        else:
            groups.append([msg])
    return groups


@dataclass(slots=True)
class _JobProgressState:
    """In-memory job lifecycle state avoiding redundant Mongo polling chatter."""

    status: str
    pending: int
    in_progress: int
    done: int
    failed: int
    changed_event: asyncio.Event

    def wake(self) -> None:
        self.changed_event.set()


class WorkerEngine:
    """Coordinates adaptive per-lane worker distribution, pin coalescing, and userbot rate limits."""

    def __init__(
        self,
        config: Config,
        db: Database,
        worker_pool: WorkerPool,
        user_sessions: UserSessionPool,
        backup_service: BackupService,
        logger_service: LogService,
        clone_sync: CloneSyncService | None = None,
    ) -> None:
        self.config = config
        self.db = db
        self.worker_pool = worker_pool
        self.user_sessions = user_sessions
        self.backup_service = backup_service
        self.logger_service = logger_service
        self.clone_sync: CloneSyncService | None = clone_sync

        self.global_limiter = GlobalTokenBucket(rate=config.lane_global_rate)
        self.lane_limiter = LaneRateLimiter(config, db)
        self.pin_manager = PinManager(
            min_interval_seconds=config.pin_rate_limit_seconds,
            coalesce=config.pin_coalesce,
        )
        self.userbot_limiter = UserbotAccountLimiter(
            plain_interval=config.userbot_plain_interval,
            restricted_per_min=config.userbot_restricted_per_min,
        )
        # Legacy aliases kept for compatibility with BackupService helper paths
        self.dest_limiter = DestinationRateLimiter(config.dest_rate_limit_seconds)
        self.pin_limiter = DestinationRateLimiter(config.pin_rate_limit_seconds)

        self._bot_cooldowns: dict[int, float] = {}
        self._bot_lane_blocked: dict[tuple[int, int], float] = {}
        self._bot_active_lane: dict[int, tuple[str, int, str]] = {}
        self._last_bot_lane: dict[int, tuple[str, int]] = {}
        self._bot_tasks: dict[int, asyncio.Task[None]] = {}
        self._restricted_lock = asyncio.Lock()

        self._job_states: dict[str, _JobProgressState] = {}
        self._job_done_events: dict[str, asyncio.Event] = {}
        self._job_switch_reason: dict[str, str] = {}

        self._pool_running = False
        self._pool_task: asyncio.Task[None] | None = None
        self._obs_task: asyncio.Task[None] | None = None
        self._lane_wake = asyncio.Event()
        self._last_lease_reclaim_ts = 0.0

        if hasattr(self.backup_service, "attach_worker_runtime"):
            self.backup_service.attach_worker_runtime(
                config=config,
                worker_pool=worker_pool,
                logger_service=logger_service,
                bot_cooldowns={},
                dest_limiter=self.dest_limiter,
                pin_limiter=self.pin_limiter,
            )

    def attach_clone_sync(self, clone_sync: CloneSyncService) -> None:
        """Attach CloneSyncService so main forwards bump head_main_id and wake sync."""
        self.clone_sync = clone_sync
        clone_sync.attach_scheduler_wake(self.wake_lanes)

    def wake_lanes(self) -> None:
        """Wake the event-driven lane assignment dispatcher immediately."""
        self._lane_wake.set()

    def clear_bot_lane_blocks(self, chat_id: int | None = None) -> None:
        """Clear cached permission blocks when promotions finish or channels re-sync."""
        if chat_id is None:
            self._bot_lane_blocked.clear()
        else:
            cid = int(chat_id)
            for k in [k for k in self._bot_lane_blocked if k[1] == cid]:
                self._bot_lane_blocked.pop(k, None)

    def _is_bot_globally_cooling(self, bot_id: int) -> bool:
        dl = self._bot_cooldowns.get(int(bot_id), 0.0)
        if dl <= 0.0:
            return False
        if time.monotonic() >= dl:
            self._bot_cooldowns.pop(int(bot_id), None)
            return False
        return True

    def _set_bot_global_cooldown(self, bot_id: int, seconds: float) -> None:
        self._bot_cooldowns[int(bot_id)] = time.monotonic() + max(0.5, float(seconds))

    def _is_bot_blocked_on_lane(self, bot_id: int, lane_id: int) -> bool:
        dl = self._bot_lane_blocked.get((int(bot_id), int(lane_id)), 0.0)
        if dl <= 0.0:
            return False
        if time.monotonic() >= dl:
            self._bot_lane_blocked.pop((int(bot_id), int(lane_id)), None)
            return False
        return True

    def notify_job_status(self, job_id: str, status: str) -> None:
        """Update cached job status and wake dispatcher / waiting tasks on Pause or Cancel."""
        st = self._job_states.get(job_id)
        if st is not None:
            st.status = status
            st.wake()
        ev = self._job_done_events.get(job_id)
        if ev is not None and status != "running":
            ev.set()
        self.wake_lanes()

    async def start_lane_pool(self) -> None:
        """Start the persistent adaptive worker distribution dispatcher and 30s observability loop."""
        if self._pool_running:
            return
        self._pool_running = True
        self._lane_wake.set()
        self._pool_task = asyncio.create_task(self._lane_dispatcher_loop(), name="lane_dispatcher")
        self._obs_task = asyncio.create_task(self._observability_loop(), name="lane_observability")

    async def stop_lane_pool(self) -> None:
        """Stop the lane dispatcher, running bot chunk tasks, observability loop, and pin queues."""
        self._pool_running = False
        self._lane_wake.set()
        for t in (self._pool_task, self._obs_task):
            if t is not None and not t.done():
                t.cancel()
                try:
                    await t
                except asyncio.CancelledError:
                    pass
        self._pool_task = None
        self._obs_task = None

        for bt in list(self._bot_tasks.values()):
            if not bt.done():
                bt.cancel()
                try:
                    await bt
                except asyncio.CancelledError:
                    pass
        self._bot_tasks.clear()
        self._bot_active_lane.clear()
        await self.pin_manager.stop_all()

    async def get_bots_in_use(
        self,
        *,
        job_id: str | None = None,
        account_id: int | None = None,
    ) -> tuple[int, int]:
        """Return (bots_in_use, healthy_bots_total) scoped globally, by job_id, or by clone account."""
        enabled_bots = await self.db.list_bots(enabled_only=True)
        healthy_total = sum(
            1
            for b in enabled_bots
            if self.worker_pool.get_client(int(b["bot_id"])) is not None
            and not self._is_bot_globally_cooling(int(b["bot_id"]))
        )
        if job_id is not None:
            in_use = sum(
                1
                for _, (_, _, jid) in self._bot_active_lane.items()
                if jid == job_id
            )
            return in_use, healthy_total
        if account_id is not None:
            links = await self.db.list_clone_links(account_id=int(account_id))
            clone_ids = {int(lnk["clone_channel_id"]) for lnk in links if lnk.get("clone_channel_id")}
            in_use = sum(
                1
                for _, (grp, lid, _) in self._bot_active_lane.items()
                if grp == "clone" and lid in clone_ids
            )
            return in_use, healthy_total
        return len(self._bot_active_lane), healthy_total

    async def _init_job_state(self, job: dict[str, Any]) -> _JobProgressState:
        job_id = job["job_id"]
        counts = await self.db.get_job_chunk_counts(job_id)
        st = _JobProgressState(
            status=str(job.get("status", "running")),
            pending=int(counts.get("pending", 0)),
            in_progress=int(counts.get("in_progress", 0)),
            done=int(counts.get("done", 0)),
            failed=int(counts.get("failed", 0)),
            changed_event=asyncio.Event(),
        )
        self._job_states[job_id] = st
        return st

    async def _ensure_main_lane_chunks_exist(self, job: dict[str, Any]) -> None:
        """Synthesize MAIN lane_chunks from legacy chunks rows if a test inserted chunks directly."""
        job_id = job["job_id"]
        existing = await self.db._retry(
            "count_main_lane_chunks",
            lambda: self.db.lane_chunks.count_documents({"job_id": job_id, "lane_group": "main"}),
        )
        if existing > 0:
            return
        legacy = await self.db._retry(
            "find_legacy_chunks_for_lanes",
            lambda: self.db.chunks.find({"job_id": job_id}).sort("chunk_index", 1).to_list(length=None),
        )
        if not legacy:
            return
        dests = [int(d) for d in (job.get("destinations") or [])]
        ch_docs = await self.db.get_channels_by_ids(dests)
        ch_type = {int(c["channel_id"]): str(c.get("type") or "channel") for c in ch_docs}
        now = utcnow()
        docs: list[dict[str, Any]] = []
        for d in dests:
            for ch in legacy:
                st_val = "done" if ch.get("status") == "done" else ("failed" if ch.get("status") == "failed" else "pending")
                docs.append(
                    {
                        "job_id": job_id,
                        "lane_id": d,
                        "lane_group": "main",
                        "chat_type": ch_type.get(d, "channel"),
                        "account_id": None,
                        "main_channel_id": None,
                        "mode": str(job.get("mode") or "fast"),
                        "source": int(job["source"]),
                        "source_title": job.get("source_title") or str(job["source"]),
                        "caption": job.get("caption"),
                        "auto_pin": bool(job.get("auto_pin", False)),
                        "chunk_index": int(ch.get("chunk_index", 0)),
                        "from_id": int(ch["from_id"]),
                        "to_id": int(ch["to_id"]),
                        "msg_ids": [int(m) for m in (ch.get("msg_ids") or [])],
                        "status": st_val,
                        "worker_id": None,
                        "lease_until": None,
                        "attempts": 0,
                        "sent_msg_ids": [],
                        "failed_msg_ids": [],
                        "pin_ok": 0,
                        "pin_failed": 0,
                        "pin_error": None,
                        "error": None,
                        "created_at": now,
                        "updated_at": now,
                    }
                )
        if docs:
            await self.db._retry("insert_synthesized_lane_chunks", lambda: self.db.lane_chunks.insert_many(docs))

    async def _cancel_pending_main_lane_chunks(self, job_id: str) -> None:
        """Delete pending/claimed MAIN lane_chunks when a job falls back to sequential UserSession."""
        await self.db._retry(
            "cancel_pending_main_lane_chunks",
            lambda: self.db.lane_chunks.delete_many(
                {"job_id": job_id, "lane_group": "main", "status": {"$in": ["pending", "claimed"]}}
            ),
        )

    # ------------------------------------------------------------------
    # MAIN ENTRY POINT
    # ------------------------------------------------------------------
    async def run_job(self, job_id: str) -> dict[str, Any] | None:
        """Execute a job via Userbot sequential or Bots adaptive lane engine."""
        ephemeral_started = False
        try:
            while True:
                job = await self.db.get_job(job_id)
                if job is None or job.get("status") != "running":
                    return job

                job_state = await self._init_job_state(job)
                sender = str(job.get("sender") or "bots")

                if sender == "userbot" or job.get("is_restricted"):
                    async with self._restricted_lock:
                        await self._run_sequential_user_job(
                            job,
                            job_state,
                            restricted=bool(job.get("is_restricted")),
                        )
                    await self.pin_manager.drain_all(timeout=5.0)
                    return await self._finalize_job(job_id)

                if job.get("use_user_reader"):
                    await self._run_user_reader_job(job, job_state)
                    job = await self.db.get_job(job_id)
                    if job is not None and job.get("is_restricted"):
                        continue
                    await self.pin_manager.drain_all(timeout=5.0)
                    return await self._finalize_job(job_id)

                await self._ensure_main_lane_chunks_exist(job)

                if not self._pool_running:
                    await self.start_lane_pool()
                    ephemeral_started = True

                done_ev = asyncio.Event()
                self._job_done_events[job_id] = done_ev
                self._job_switch_reason.pop(job_id, None)
                self.wake_lanes()

                await self._wait_for_main_lane_job(job_id, job_state, done_ev)
                switch_reason = self._job_switch_reason.pop(job_id, None)
                if switch_reason == "restricted":
                    log.info("Job %s detected restricted content; switching to sequential user session", job_id)
                    await self._cancel_pending_main_lane_chunks(job_id)
                    await self.db.set_job_restricted(job_id, True)
                    await self.db.reset_inflight_chunks_for_recovery(job_id)
                    continue
                if switch_reason == "user_reader":
                    log.info("Job %s workers lack source access; switching to user session reader", job_id)
                    await self._cancel_pending_main_lane_chunks(job_id)
                    await self.db.set_job_use_user_reader(job_id, True)
                    await self.db.reset_inflight_chunks_for_recovery(job_id)
                    continue

                # Drain quick pins before finishing so completion counts stay accurate
                drain_wait = 5.0 if float(self.config.pin_rate_limit_seconds) <= 1.0 else 1.0
                await self.pin_manager.drain_all(timeout=drain_wait)
                return await self._finalize_job(job_id)
        finally:
            self._job_states.pop(job_id, None)
            self._job_done_events.pop(job_id, None)
            self._job_switch_reason.pop(job_id, None)
            if ephemeral_started:
                await self.stop_lane_pool()

    async def _wait_for_main_lane_job(
        self,
        job_id: str,
        job_state: _JobProgressState,
        done_ev: asyncio.Event,
    ) -> None:
        """Wait until all MAIN lane_chunks for job_id finish, pause, cancel, or switch mode."""
        while True:
            if job_id in self._job_switch_reason:
                return
            job_doc = await self.db.get_job(job_id)
            if job_doc is None or job_doc.get("status") != "running":
                job_state.status = str(job_doc.get("status") if job_doc else "cancelled")
                return
            counts = await self.db.get_job_chunk_counts(job_id)
            if counts.get("pending", 0) == 0 and counts.get("in_progress", 0) == 0:
                return
            # Wait for wake notification or short check interval
            done_ev.clear()
            try:
                await asyncio.wait_for(done_ev.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                pass

    async def _finalize_job(self, job_id: str) -> dict[str, Any] | None:
        job = await self.db.get_job(job_id)
        if job is None or job.get("status") in ("cancelled", "paused"):
            return job
        counts = await self.db.get_job_chunk_counts(job_id)
        if counts.get("pending", 0) > 0 or counts.get("in_progress", 0) > 0:
            return job
        # Emit async pin summary to log channel when auto-pin produced pin counts
        chunks = await self.db.get_job_chunks(job_id)
        total_pin_ok = sum(int(c.get("pin_ok") or 0) for c in chunks)
        total_pin_failed = sum(int(c.get("pin_failed") or 0) for c in chunks)
        first_pin_err = next((str(c.get("pin_error")) for c in chunks if c.get("pin_error")), None)
        if total_pin_ok > 0 or total_pin_failed > 0:
            pin_line = f"Job {job_id} Pins: Pinned {total_pin_ok}, failed {total_pin_failed}"
            if total_pin_failed > 0 and first_pin_err:
                pin_line += f" ({first_pin_err})"
            await self.logger_service.log_chunk(job_id, f"{job_id}_pins", pin_line)
        has_errors = counts.get("failed", 0) > 0 or counts.get("partial_failures", 0) > 0
        if counts.get("done", 0) == 0 and counts.get("failed", 0) > 0:
            final_status = "failed"
        elif has_errors:
            final_status = "completed_with_errors"
        else:
            final_status = "completed"
        return await self.db.finish_job(job_id, final_status)

    # ------------------------------------------------------------------
    # ADAPTIVE LANE DISPATCHER & OBSERVABILITY
    # ------------------------------------------------------------------
    async def _observability_loop(self) -> None:
        """Emit 30s `[lane]` status lines for every active lane."""
        try:
            while self._pool_running:
                await asyncio.sleep(30.0)
                if not self._pool_running:
                    break
                try:
                    await self._log_lane_observability_once()
                except Exception as exc:
                    log.debug("Observability tick error: %s", exc)
        except asyncio.CancelledError:
            pass

    async def _log_lane_observability_once(self) -> None:
        running_jobs = await self.db.list_running_jobs()
        running_main_ids = {
            j["job_id"]
            for j in running_jobs
            if str(j.get("sender") or "bots") == "bots"
            and not j.get("is_restricted")
            and not j.get("use_user_reader")
        }
        snapshots = await self.db.list_active_lane_snapshots(running_main_ids)
        for snap in snapshots:
            chat_id = int(snap["lane_id"])
            group = str(snap["lane_group"])
            busy = snap["busy_bots"] | {
                bid
                for bid, (grp, lid, _) in self._bot_active_lane.items()
                if grp == group and lid == chat_id
            }
            if snap["backlog_chunks"] <= 0 and not busy:
                continue
            rate = self.lane_limiter.current_rate(chat_id)
            floods = self.lane_limiter.floods_5m(chat_id)
            log.info(
                "[lane] chat=%s group=%s rate=%.2f/s bots=%d backlog=%d floods_5m=%d",
                chat_id,
                group,
                rate,
                len(busy),
                int(snap["backlog_chunks"]),
                floods,
            )

    async def _lane_dispatcher_loop(self) -> None:
        """Event-driven + periodic (2s/1s) coordinator assigning idle bots to ready lanes."""
        try:
            while self._pool_running:
                self._lane_wake.clear()
                any_cooling_backlog = False
                try:
                    any_cooling_backlog = await self._dispatch_once()
                except MongoUnreachableError:
                    log.warning("Lane dispatcher paused briefly due to MongoDB timeout")
                    await asyncio.sleep(5.0)
                    continue
                except Exception as exc:
                    log.exception("Lane dispatcher cycle error: %s", exc)

                timeout = 1.0 if any_cooling_backlog else 2.0
                try:
                    await asyncio.wait_for(self._lane_wake.wait(), timeout=timeout)
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            pass

    async def _dispatch_once(self) -> bool:
        """Run one assignment pass across healthy bots and active MAIN/CLONE lanes."""
        now_m = time.monotonic()
        reclaim_interval = min(5.0, max(0.5, float(self.config.effective_chunk_lease_seconds) * 0.5))
        if now_m - self._last_lease_reclaim_ts >= reclaim_interval:
            self._last_lease_reclaim_ts = now_m
            await self.db.reclaim_expired_lane_leases()

        # Reap finished bot tasks cleanly
        for bid, t in list(self._bot_tasks.items()):
            if t.done():
                self._bot_tasks.pop(bid, None)
                self._bot_active_lane.pop(bid, None)

        running_jobs = await self.db.list_running_jobs()
        main_jobs_by_id = {
            j["job_id"]: j
            for j in running_jobs
            if str(j.get("sender") or "bots") == "bots"
            and not j.get("is_restricted")
            and not j.get("use_user_reader")
        }
        for jid, jdoc in main_jobs_by_id.items():
            if jid not in self._job_states:
                await self._init_job_state(jdoc)

        snapshots = await self.db.list_active_lane_snapshots(set(main_jobs_by_id.keys()))
        if not snapshots:
            for jid, ev in list(self._job_done_events.items()):
                ev.set()
            return False

        # Filter out paused/unlinked/error clones so their pending chunks do not dispatch
        clone_links = await self.db.list_clone_links()
        inactive_clones = {
            int(lnk["clone_channel_id"])
            for lnk in clone_links
            if lnk.get("state") in ("paused", "unlinked", "error")
            and lnk.get("clone_channel_id") is not None
        }
        paused_accounts = {
            int(acc["user_id"])
            for acc in await self.db.list_accounts()
            if acc.get("paused")
        }

        lane_demands: list[LaneDemand] = []
        snap_by_key: dict[tuple[str, int], dict[str, Any]] = {}
        any_cooling_backlog = False

        active_main_with_work: set[str] = set()
        for snap in snapshots:
            grp = str(snap["lane_group"])
            lid = int(snap["lane_id"])
            jid = str(snap["job_id"])
            if grp == "main":
                active_main_with_work.add(jid)
            else:
                acc_id = snap.get("account_id")
                if lid in inactive_clones or (acc_id is not None and int(acc_id) in paused_accounts):
                    continue

            cooling = self.lane_limiter.is_cooling_down(lid)
            if cooling and int(snap["backlog_chunks"]) > 0:
                any_cooling_backlog = True
            busy_set = set(snap["busy_bots"]) | {
                bid
                for bid, (bgrp, blid, _) in self._bot_active_lane.items()
                if bgrp == grp and blid == lid
            }
            snap_by_key[(grp, lid)] = snap
            lane_demands.append(
                LaneDemand(
                    lane_id=lid,
                    lane_group=grp,
                    mode=str(snap.get("mode") or "fast"),
                    chat_type=str(snap.get("chat_type") or "channel"),
                    backlog_chunks=int(snap["backlog_chunks"]),
                    busy_bots=busy_set,
                    cooling_down=cooling,
                    job_id=jid,
                )
            )

        # Wake any job_done_event whose MAIN chunks have all completed
        for jid, ev in list(self._job_done_events.items()):
            if jid not in active_main_with_work:
                ev.set()

        if not lane_demands:
            return any_cooling_backlog

        enabled_bots = await self.db.list_bots(enabled_only=True)
        healthy_bots: list[int] = []
        bot_name_map: dict[int, str] = {}
        for b in enabled_bots:
            bid = int(b["bot_id"])
            if self.worker_pool.get_client(bid) is None:
                continue
            if self._is_bot_globally_cooling(bid):
                continue
            healthy_bots.append(bid)
            bot_name_map[bid] = b.get("name") or f"Worker {bid}"

        if not healthy_bots:
            return any_cooling_backlog

        # Exclude idle bots blocked from all currently ready lanes, while keeping them free otherwise
        eligible_demands = lane_demands
        assignments = compute_lane_assignments(
            healthy_bots,
            eligible_demands,
            last_bot_lane=self._last_bot_lane,
            max_bots_per_lane=self.config.lane_max_bots,
        )

        # If a bot was assigned to a lane where it has a recent admin block, fall back to any unblocked lane
        for bot_id, (grp, lid) in assignments.items():
            if bot_id in self._bot_tasks or bot_id in self._bot_active_lane:
                continue
            if self._is_bot_blocked_on_lane(bot_id, lid):
                alt = next(
                    (
                        (d.lane_group, d.lane_id)
                        for d in eligible_demands
                        if not d.cooling_down
                        and d.backlog_chunks > 0
                        and not self._is_bot_blocked_on_lane(bot_id, d.lane_id)
                        and (d.mode != "ordered" or not d.busy_bots)
                    ),
                    None,
                )
                if alt is None:
                    continue
                grp, lid = alt

            snap = snap_by_key.get((grp, lid))
            if snap is None:
                continue
            jid = str(snap["job_id"])
            bname = bot_name_map.get(bot_id, f"Worker {bot_id}")
            self._bot_active_lane[bot_id] = (grp, lid, jid)
            task = asyncio.create_task(
                self._run_bot_lane_chunk_task(
                    bot_id=bot_id,
                    bot_name=bname,
                    lane_group=grp,
                    lane_id=lid,
                    job_id=jid if grp == "main" else None,
                ),
                name=f"lane_bot_{bot_id}_{grp}_{lid}",
            )
            self._bot_tasks[bot_id] = task

        return any_cooling_backlog

    async def _run_bot_lane_chunk_task(
        self,
        *,
        bot_id: int,
        bot_name: str,
        lane_group: str,
        lane_id: int,
        job_id: str | None,
    ) -> None:
        """Execute one claimed chunk on (lane_group, lane_id) and wake dispatcher immediately."""
        chunk: dict[str, Any] | None = None
        try:
            if self.lane_limiter.is_cooling_down(lane_id):
                return
            client = self.worker_pool.get_client(bot_id)
            if client is None:
                return

            lease_s = self.config.effective_chunk_lease_seconds
            chunk = await self.db.claim_next_pending_lane_chunk(
                lane_id,
                bot_id,
                job_id=job_id,
                lane_group=lane_group,
                lease_seconds=lease_s,
            )
            if chunk is None:
                return

            # Ordered mode strict guard: do not overtake an earlier pending/claimed chunk on this lane
            if chunk.get("mode") == "ordered" and lane_group == "clone":
                earlier = await self.db._retry(
                    "check_earlier_clone_chunk",
                    lambda: self.db.lane_chunks.count_documents(
                        {
                            "lane_group": "clone",
                            "lane_id": int(lane_id),
                            "status": {"$in": ["pending", "claimed"]},
                            "from_id": {"$lt": int(chunk["from_id"])},
                        }
                    ),
                )
                if earlier > 0:
                    await self.db.release_lane_chunk_to_pending(chunk["_id"], worker_id=bot_id)
                    return

            self._last_bot_lane[bot_id] = (lane_group, lane_id)
            await self._execute_lane_chunk(chunk=chunk, client=client, bot_id=bot_id, bot_name=bot_name)
        except ChunkLeaseLost as exc:
            log.warning("[lane_lease_lost] bot=%s lane=%s (%s)", bot_id, lane_id, exc)
        except RestrictedSourceDetected:
            if lane_group == "main" and chunk is not None:
                jid = str(chunk["job_id"])
                await self.db.release_lane_chunk_to_pending(chunk["_id"], worker_id=bot_id)
                self._job_switch_reason[jid] = "restricted"
                ev = self._job_done_events.get(jid)
                if ev is not None:
                    ev.set()
            elif lane_group == "clone" and chunk is not None:
                await self.db.release_lane_chunk_to_pending(
                    chunk["_id"], worker_id=bot_id, error="mirror_blocked"
                )
                main_cid = chunk.get("main_channel_id")
                acc_id = chunk.get("account_id")
                reason = "Source destination restricts forwarding (mirror blocked)"
                if main_cid and acc_id:
                    await self.db.set_mirror_blocked(int(main_cid), int(acc_id), True, reason)
                await self.db.update_clone_link(int(lane_id), state="error", error_reason=reason)
        except WorkerSourceAccessError as exc:
            if lane_group == "main" and chunk is not None:
                jid = str(chunk["job_id"])
                await self.db.release_lane_chunk_to_pending(chunk["_id"], worker_id=bot_id)
                self._job_switch_reason[jid] = "user_reader"
                ev = self._job_done_events.get(jid)
                if ev is not None:
                    ev.set()
            elif lane_group == "clone" and chunk is not None:
                err_txt = str(exc) or "Lost access to main channel"
                await self.db.release_lane_chunk_to_pending(chunk["_id"], worker_id=bot_id, error=err_txt)
                await self.db.update_clone_link(int(lane_id), state="error", error_reason=err_txt)
        except MongoUnreachableError:
            log.warning("Worker %s hit MongoDB outage on lane %s; releasing cleanly", bot_id, lane_id)
        except asyncio.CancelledError:
            if chunk is not None:
                try:
                    await self.db.release_lane_chunk_to_pending(chunk["_id"], worker_id=bot_id)
                except Exception:
                    pass
            raise
        except Exception as exc:
            log.warning("Lane chunk execution failed on lane=%s bot=%s: %s", lane_id, bot_name, exc)
            if chunk is not None:
                await self._handle_lane_chunk_exception(chunk, exc, bot_id)
        finally:
            self._bot_active_lane.pop(bot_id, None)
            self._bot_tasks.pop(bot_id, None)
            if self.lane_limiter.is_cooling_down(lane_id) and self._last_bot_lane.get(bot_id) == (lane_group, lane_id):
                self._last_bot_lane.pop(bot_id, None)
            if job_id:
                ev = self._job_done_events.get(job_id)
                if ev is not None:
                    ev.set()
            self._lane_wake.set()

    async def _execute_lane_chunk(
        self,
        *,
        chunk: dict[str, Any],
        client: Client,
        bot_id: int,
        bot_name: str,
    ) -> None:
        """Copy one claimed lane chunk message-by-message (albums as unit) under adaptive limits."""
        chunk_id = chunk["_id"]
        job_id = str(chunk["job_id"])
        lane_id = int(chunk["lane_id"])
        lane_group = str(chunk.get("lane_group") or "main")
        chat_type = str(chunk.get("chat_type") or "channel")
        source_id = int(chunk["source"])
        source_title = str(chunk.get("source_title") or source_id)
        msg_ids = [int(m) for m in (chunk.get("msg_ids") or [])]
        custom_caption: str | None = chunk.get("caption")
        auto_pin: bool = bool(chunk.get("auto_pin", False))
        lease_s = self.config.effective_chunk_lease_seconds

        async def _heartbeat(extra_s: int = 0) -> None:
            ok = await self.db.renew_lane_chunk_lease(chunk_id, bot_id, lease_s + max(0, int(extra_s)))
            if not ok:
                raise ChunkLeaseLost(
                    f"Fenced heartbeat rejected worker={bot_id} lane={lane_id} range={chunk.get('from_id')}-{chunk.get('to_id')}"
                )

        # Ensure job / clone is still runnable before fetching
        if lane_group == "main":
            st = self._job_states.get(job_id)
            if st is not None and st.status != "running":
                await self.db.release_lane_chunk_to_pending(chunk_id, worker_id=bot_id)
                return
        else:
            lnk = await self.db.get_clone_link(lane_id)
            if lnk is None or lnk.get("state") in ("paused", "unlinked", "error"):
                await self.db.release_lane_chunk_to_pending(chunk_id, worker_id=bot_id)
                return

        # Fetch source batch from source_id (or main_channel_id for clones)
        try:
            fetched = await client.get_messages(source_id, msg_ids)
        except errors.FloodWait as fw:
            wait_s = extract_wait_seconds(fw) or 5
            log.warning(
                "[floodwait] method=get_messages chat=%s bot=%s wait=%ss lane=%s (switching lanes without sleep)",
                source_id,
                bot_name,
                wait_s,
                lane_id,
            )
            self._set_bot_global_cooldown(bot_id, min(float(wait_s + 1), 15.0))
            await self.db.release_lane_chunk_to_pending(
                chunk_id, worker_id=bot_id, error=f"FloodWait {wait_s}s on get_messages"
            )
            return
        except (errors.ChannelPrivate, errors.ChannelInvalid, errors.PeerIdInvalid, errors.ChatAdminRequired) as exc:
            if lane_group == "main" and await self.user_sessions.find_session_for_chat(source_id) is not None:
                raise WorkerSourceAccessError(format_rpc_error(exc)) from exc
            raise WorkerSourceAccessError(format_rpc_error(exc)) from exc

        await _heartbeat(0)

        msg_list = fetched if isinstance(fetched, list) else ([fetched] if fetched else [])
        valid_msgs = [
            m for m in msg_list
            if m is not None and not getattr(m, "empty", False) and not getattr(m, "service", None)
        ]

        if not valid_msgs:
            ok_done = await self.db.complete_lane_chunk(
                chunk_id,
                worker_id=bot_id,
                sent_msg_ids=[],
                failed_msg_ids=[],
                error=None,
            )
            if not ok_done:
                raise ChunkLeaseLost("Empty lane chunk fenced complete rejected")
            if lane_group == "clone" and self.clone_sync is not None:
                await self.clone_sync.on_clone_chunk_done(
                    clone_channel_id=lane_id,
                    chunk_to_id=int(chunk["to_id"]),
                    copied_delta=0,
                )
            return

        if any(getattr(m, "has_protected_content", False) for m in valid_msgs):
            raise RestrictedSourceDetected("Source messages have protected content")

        lane_ch = await self.db.get_channel(lane_id)
        if lane_ch:
            lane_title = str(lane_ch.get("title") or lane_id)
        elif lane_group == "clone":
            lnk_doc = await self.db.get_clone_link(lane_id)
            lane_title = str((lnk_doc or {}).get("clone_title") or lane_id)
        else:
            lane_title = str(lane_id)

        groups = _group_messages_for_copy(valid_msgs)
        valid_id_set = {int(m.id) for m in valid_msgs}
        # Any missing/deleted IDs in [from_id..to_id] are considered skipped cleanly
        processed_src_ids: set[int] = {mid for mid in msg_ids if mid not in valid_id_set}

        copied_dest_ids: list[int] = []
        sent_src_ids: list[int] = []
        sent_pairs: list[dict[str, int]] = []
        failed_src_ids: list[int] = []
        first_err: str | None = None
        pin_ok_cnt = 0
        pin_fail_cnt = 0
        first_pin_err: str | None = None
        flood_interrupted = False
        flood_err_msg: str | None = None

        async def _on_pin_done(ok_p: bool, err_p: str | None) -> None:
            upd: dict[str, Any] = {"$inc": {"pin_ok": 1} if ok_p else {"pin_failed": 1}}
            if not ok_p and err_p:
                upd["$set"] = {"pin_error": err_p}
            await self.db._retry(
                "record_lane_pin_result",
                lambda: self.db.lane_chunks.update_one({"_id": chunk_id}, upd),
            )

        for grp in groups:
            # Check job / clone cancellation mid-chunk so Pause/Cancel is respected cleanly
            if lane_group == "main":
                st = self._job_states.get(job_id)
                if st is not None and st.status != "running":
                    remaining = [mid for mid in msg_ids if mid not in processed_src_ids]
                    await self.db.save_partial_and_release_lane_chunk(
                        chunk_id,
                        bot_id,
                        sent_msg_ids=copied_dest_ids,
                        remaining_msg_ids=remaining,
                        error=None,
                        sent_pairs=sent_pairs if lane_group == "clone" else None,
                    )
                    return

            # Atomic sent_log idempotency reservation BEFORE copying each item
            reserved_grp: list[Any] = []
            for m in grp:
                if await self.db.reserve_sent_log(job_id, lane_id, int(m.id), worker_id=bot_id):
                    reserved_grp.append(m)
                else:
                    log.info(
                        "[sent_log_skip] job=%s lane=%s msg=%s already reserved",
                        job_id,
                        lane_id,
                        m.id,
                    )
                    processed_src_ids.add(int(m.id))

            if not reserved_grp:
                continue

            # Acquire lane token(s) + global token(s) WITHOUT sleeping on lane cooldown
            try:
                await self.lane_limiter.acquire(lane_id, chat_type=chat_type, count=len(reserved_grp))
            except LaneCoolingDown as lcd:
                for rm in reserved_grp:
                    await self.db.release_sent_log(job_id, lane_id, int(rm.id))
                remaining = [mid for mid in msg_ids if mid not in processed_src_ids]
                flood_interrupted = True
                flood_err_msg = f"Lane cooling down ({lcd.remaining_seconds:.1f}s)"
                await self.db.save_partial_and_release_lane_chunk(
                    chunk_id,
                    bot_id,
                    sent_msg_ids=copied_dest_ids,
                    remaining_msg_ids=remaining,
                    error=flood_err_msg,
                    sent_pairs=sent_pairs if lane_group == "clone" else None,
                )
                break

            await self.global_limiter.acquire(count=len(reserved_grp))

            method_name = "send_media_group" if len(reserved_grp) > 1 else "copy_message"
            self.pin_manager.notify_copy_start()
            try:
                if len(reserved_grp) > 1:
                    sent_album = await self._send_album_unit(
                        client=client,
                        source_id=source_id,
                        lane_id=lane_id,
                        grp=reserved_grp,
                        custom_caption=custom_caption,
                    )
                    for rm in reserved_grp:
                        processed_src_ids.add(int(rm.id))
                        sent_src_ids.append(int(rm.id))
                    for rm, s in zip(reserved_grp, sent_album):
                        if s is not None:
                            sent_pairs.append({"main_id": int(rm.id), "clone_id": int(s.id)})
                    copied_dest_ids.extend(int(s.id) for s in sent_album if s is not None)
                else:
                    m_single = reserved_grp[0]
                    sent_obj = await self._copy_single_message(
                        client=client,
                        source_id=source_id,
                        lane_id=lane_id,
                        msg=m_single,
                        custom_caption=custom_caption,
                    )
                    if sent_obj is not None:
                        copied_id = int(sent_obj.id)
                        copied_dest_ids.append(copied_id)
                        processed_src_ids.add(int(m_single.id))
                        sent_src_ids.append(int(m_single.id))
                        sent_pairs.append({"main_id": int(m_single.id), "clone_id": copied_id})
                        is_text = bool(getattr(m_single, "text", None) and not getattr(m_single, "media", None))
                        if auto_pin and is_text:
                            self.pin_manager.enqueue(
                                client=client,
                                chat_id=lane_id,
                                msg_id=copied_id,
                                actor_name=bot_name,
                                on_done=_on_pin_done,
                            )
                    else:
                        await self.db.release_sent_log(job_id, lane_id, int(m_single.id))
                        processed_src_ids.add(int(m_single.id))
                        failed_src_ids.append(int(m_single.id))
                        first_err = first_err or "Empty copy response"
            except errors.FloodWait as fw:
                wait_s = extract_wait_seconds(fw) or 5
                for rm in reserved_grp:
                    await self.db.release_sent_log(job_id, lane_id, int(rm.id))
                before_r, after_r = await self.lane_limiter.record_flood_wait(
                    lane_id, wait_s, chat_type=chat_type
                )
                log.warning(
                    "[floodwait] method=%s chat=%s bot=%s wait=%ss lane_rate=%.3f/s->%.3f/s",
                    method_name,
                    lane_id,
                    bot_name,
                    wait_s,
                    before_r,
                    after_r,
                )
                remaining = [mid for mid in msg_ids if mid not in processed_src_ids]
                flood_interrupted = True
                flood_err_msg = f"FloodWait {wait_s}s"
                await self.db.save_partial_and_release_lane_chunk(
                    chunk_id,
                    bot_id,
                    sent_msg_ids=copied_dest_ids,
                    remaining_msg_ids=remaining,
                    error=flood_err_msg,
                    sent_pairs=sent_pairs if lane_group == "clone" else None,
                )
                break
            except errors.ChatForwardsRestricted:
                for rm in reserved_grp:
                    await self.db.release_sent_log(job_id, lane_id, int(rm.id))
                raise
            except (errors.ChatAdminRequired, errors.ChatWriteForbidden, errors.ChannelPrivate) as perm_exc:
                err_txt = format_rpc_error(perm_exc)
                for rm in reserved_grp:
                    await self.db.release_sent_log(job_id, lane_id, int(rm.id))
                self._bot_lane_blocked[(bot_id, lane_id)] = time.monotonic() + 300.0
                if lane_group == "clone":
                    await self.db.release_lane_chunk_to_pending(chunk_id, worker_id=bot_id, error=err_txt)
                    await self.db.update_clone_link(
                        lane_id,
                        state="error",
                        error_reason=f"Lost access to {lane_title}.",
                    )
                    return
                for rm in reserved_grp:
                    processed_src_ids.add(int(rm.id))
                    failed_src_ids.append(int(rm.id))
                first_err = first_err or err_txt
            except Exception as exc:
                err_txt = format_rpc_error(exc)
                for rm in reserved_grp:
                    await self.db.release_sent_log(job_id, lane_id, int(rm.id))
                    processed_src_ids.add(int(rm.id))
                    failed_src_ids.append(int(rm.id))
                first_err = first_err or err_txt
            finally:
                self.pin_manager.notify_copy_end()

            await _heartbeat(0)

        # Bump head_main_id for any sent MAIN messages immediately (clones stay level-ordered!)
        if lane_group == "main" and copied_dest_ids:
            await self.db.bump_clone_head(lane_id, max(copied_dest_ids))
            if self.clone_sync is not None:
                self.clone_sync.wake()

        if sent_src_ids or failed_src_ids:
            await self.db.record_worker_result(
                job_id,
                bot_id,
                len(sent_src_ids),
                len(failed_src_ids),
                None,
            )

        if copied_dest_ids or failed_src_ids:
            log_line = format_chunk_log_line(
                bot_name=bot_name,
                source_name=source_title,
                dest_name=lane_title,
                dest_id=lane_id,
                source_id=source_id,
                show_source_id=self.config.log_show_source_id,
                success_count=len(sent_src_ids),
                total_count=len(sent_src_ids) + len(failed_src_ids),
                failed_count=len(failed_src_ids),
                error_reason=first_err or flood_err_msg,
                account_names=[],
                sender="bots" if lane_group == "main" else None,
                pin_ok=pin_ok_cnt,
                pin_failed=pin_fail_cnt,
                pin_error=first_pin_err,
            )
            await self.logger_service.log_chunk(job_id, chunk_id, log_line)

        if flood_interrupted:
            return

        mark_failed = len(sent_src_ids) == 0 and len(failed_src_ids) > 0
        ok_done = await self.db.complete_lane_chunk(
            chunk_id,
            worker_id=bot_id,
            sent_msg_ids=copied_dest_ids,
            failed_msg_ids=sorted(failed_src_ids),
            error=first_err,
            mark_failed=mark_failed,
            sent_pairs=sent_pairs if lane_group == "clone" else None,
        )
        if not ok_done:
            raise ChunkLeaseLost(
                f"Fenced complete_lane_chunk rejected worker={bot_id} lane={lane_id} range={chunk.get('from_id')}-{chunk.get('to_id')}"
            )

        if lane_group == "clone" and self.clone_sync is not None and not mark_failed:
            await self.clone_sync.on_clone_chunk_done(
                clone_channel_id=lane_id,
                chunk_to_id=int(chunk["to_id"]),
                copied_delta=len(sent_src_ids),
            )

    async def _copy_single_message(
        self,
        *,
        client: Client,
        source_id: int,
        lane_id: int,
        msg: Any,
        custom_caption: str | None,
    ) -> Any | None:
        """Copy one single message to `lane_id` without forward tags."""
        if custom_caption is not None and _is_captionable_media(msg):
            if hasattr(msg, "copy"):
                return await msg.copy(lane_id, caption=custom_caption, parse_mode=enums.ParseMode.HTML)
            if hasattr(client, "copy_message"):
                return await client.copy_message(
                    chat_id=lane_id,
                    from_chat_id=source_id,
                    message_id=int(msg.id),
                    caption=custom_caption,
                    parse_mode=enums.ParseMode.HTML,
                )
        else:
            if hasattr(msg, "copy"):
                return await msg.copy(lane_id)
            if hasattr(client, "copy_message"):
                return await client.copy_message(
                    chat_id=lane_id,
                    from_chat_id=source_id,
                    message_id=int(msg.id),
                )
        if hasattr(client, "forward_messages"):
            res = await client.forward_messages(
                chat_id=lane_id,
                from_chat_id=source_id,
                message_ids=[int(msg.id)],
                hide_sender_name=True,
            )
            res_list = res if isinstance(res, list) else ([res] if res else [])
            return res_list[0] if res_list else None
        return None

    async def _send_album_unit(
        self,
        *,
        client: Client,
        source_id: int,
        lane_id: int,
        grp: list[Any],
        custom_caption: str | None,
    ) -> list[Any]:
        """Copy a media_group album as an atomic unit, falling back per item if InputMedia fails."""
        media_items = []
        for idx, m in enumerate(grp):
            if custom_caption is not None:
                cap = custom_caption if idx == 0 else ""
                pm = enums.ParseMode.HTML
                entities = None
            else:
                cap = getattr(m, "caption", None) or ""
                pm = None
                entities = getattr(m, "caption_entities", None)
            im = _to_input_media(m, caption=cap, parse_mode=pm)
            if im is not None:
                if entities is not None and custom_caption is None:
                    im.caption_entities = entities
                media_items.append(im)
        if len(media_items) == len(grp):
            sent_album = await client.send_media_group(lane_id, media=media_items)
            return list(sent_album or [])
        out: list[Any] = []
        for m in grp:
            s = await self._copy_single_message(
                client=client,
                source_id=source_id,
                lane_id=lane_id,
                msg=m,
                custom_caption=custom_caption,
            )
            if s is not None:
                out.append(s)
        return out

    async def _handle_lane_chunk_exception(
        self,
        chunk: dict[str, Any],
        exc: BaseException,
        bot_id: int,
    ) -> bool:
        err = format_rpc_error(exc)
        attempts = int(chunk.get("attempts", 1))
        if attempts >= self.config.max_chunk_attempts:
            return await self.db.complete_lane_chunk(
                chunk["_id"],
                worker_id=bot_id,
                sent_msg_ids=[],
                failed_msg_ids=[int(m) for m in (chunk.get("msg_ids") or [])],
                error=err,
                mark_failed=True,
            )
        await self.db.release_lane_chunk_to_pending(chunk["_id"], worker_id=bot_id, error=err)
        return False

    # ------------------------------------------------------------------
    # USERBOT / RESTRICTED SEQUENTIAL MODE
    # ------------------------------------------------------------------
    async def _run_user_reader_job(self, job: dict[str, Any], job_state: _JobProgressState) -> None:
        await self._run_sequential_user_job(job, job_state, restricted=False)

    async def _run_sequential_user_job(
        self,
        job: dict[str, Any],
        job_state: _JobProgressState,
        *,
        restricted: bool,
    ) -> None:
        job_id = job["job_id"]
        source_id = int(job["source"])
        sender = str(job.get("sender") or "bots")

        user_client: Client | None = None
        chosen_acc = job.get("account_id")
        if sender == "userbot":
            if chosen_acc is not None:
                user_client = self.user_sessions.get_session(int(chosen_acc))
            else:
                user_client = self.user_sessions.get_owner_session() or self.user_sessions.get_primary_session()
        else:
            if chosen_acc is not None:
                user_client = self.user_sessions.get_session(int(chosen_acc))
            if user_client is None:
                owner_sess = self.user_sessions.get_owner_session()
                if owner_sess is not None:
                    try:
                        await resolve_channel_safely(owner_sess, source_id)
                        user_client = owner_sess
                    except Exception:
                        pass
            if user_client is None:
                found = await self.user_sessions.find_session_for_chat(source_id)
                if found is not None:
                    user_client, _ = found

        if user_client is None:
            fail_msg = (
                "Chosen userbot account session is not available (logged out or offline)."
                if sender == "userbot" and job.get("account_id") is not None
                else (
                    "Owner session not available. Run Setup first."
                    if sender == "userbot"
                    else "No logged-in user session has access to source channel"
                )
            )
            await self._fail_remaining_chunks(job_id, fail_msg)
            return

        me = await with_flood_wait(
            user_client.get_me,
            method="get_me",
            chat_id=source_id,
            bot_name="userbot" if sender == "userbot" else "user_session",
        )
        raw_name = job.get("account_name") or getattr(me, "first_name", None) or f"User {me.id}"
        actor_id = int(me.id)
        actor_name = f"Userbot {raw_name}" if sender == "userbot" else raw_name

        lease_s = max(self.config.effective_chunk_lease_seconds, 120)
        while True:
            if job_state.status != "running":
                return
            chunk = await self.db.claim_next_pending_chunk(
                job_id,
                actor_id,
                lease_seconds=lease_s,
            )
            if chunk is None:
                return
            try:
                await self._execute_sequential_chunk(
                    job=job,
                    chunk=chunk,
                    client=user_client,
                    actor_name=actor_name,
                    restricted=restricted,
                    sender=sender,
                    userbot_actor_id=actor_id if sender == "userbot" else None,
                )
            except ChunkLeaseLost as exc:
                log.warning("[chunk_lease_lost] sequential job=%s actor=%s (%s)", job_id, actor_id, exc)
                continue
            except RestrictedSourceDetected:
                await self.db.set_job_restricted(job_id, True)
                await self.db.release_chunk_to_pending(
                    chunk["_id"],
                    worker_id=actor_id,
                    job_id=job_id,
                    chunk_range=f"{chunk.get('from_id')}-{chunk.get('to_id')}",
                    reason="restricted_switch",
                )
                restricted = True
                continue
            except MongoUnreachableError:
                raise
            except Exception as exc:
                await self._handle_chunk_exception(chunk, exc, None)
            if sender != "userbot":
                await asyncio.sleep(self.config.restricted_delay_seconds)

    async def _execute_sequential_chunk(
        self,
        *,
        job: dict[str, Any],
        chunk: dict[str, Any],
        client: Client,
        actor_name: str,
        restricted: bool,
        sender: str,
        userbot_actor_id: int | None,
    ) -> tuple[int, int]:
        job_id = job["job_id"]
        source_id = int(job["source"])
        source_title = job.get("source_title") or str(source_id)
        msg_ids: list[int] = [int(i) for i in (chunk.get("msg_ids") or [])]
        destinations: list[int] = [int(d) for d in (job.get("destinations") or [])]
        custom_caption: str | None = job.get("caption")
        auto_pin: bool = bool(job.get("auto_pin", False))
        lease_owner_id: int | None = chunk.get("worker_id")
        lease_s = self.config.effective_chunk_lease_seconds

        async def _heartbeat(extra_s: int = 0) -> None:
            if lease_owner_id is not None:
                ok = await self.db.renew_chunk_lease(
                    chunk["_id"],
                    int(lease_owner_id),
                    lease_s + max(0, int(extra_s)),
                )
                if not ok:
                    raise ChunkLeaseLost(f"Lease lost for sequential chunk {chunk.get('from_id')}-{chunk.get('to_id')}")
            else:
                await self.db.refresh_chunk_lease(chunk["_id"], lease_s + max(0, int(extra_s)))

        async def _on_wait(sleep_s: int) -> None:
            if userbot_actor_id is not None:
                self.userbot_limiter.record_flood_wait(userbot_actor_id, sleep_s)
            await _heartbeat(sleep_s)

        fetched = await with_flood_wait(
            lambda: client.get_messages(source_id, msg_ids),
            on_wait=_on_wait,
            method="get_messages",
            chat_id=source_id,
            bot_name=actor_name,
        )
        await _heartbeat(0)
        msg_list = fetched if isinstance(fetched, list) else ([fetched] if fetched else [])
        valid_msgs = [
            m for m in msg_list
            if m is not None and not getattr(m, "empty", False) and not getattr(m, "service", None)
        ]

        if not valid_msgs:
            ok_done = await self.db.complete_chunk(
                chunk["_id"],
                sent=[],
                error=None,
                failed_msg_ids=[],
                worker_id=lease_owner_id,
            )
            if not ok_done:
                raise ChunkLeaseLost("Fenced complete_chunk failed on empty chunk")
            return 0, 0

        if not restricted and any(getattr(m, "has_protected_content", False) for m in valid_msgs):
            raise RestrictedSourceDetected("Source messages have protected content")

        dest_docs = await self.db.get_channels_by_ids(destinations)
        dest_title_map = {int(d["channel_id"]): (d.get("title") or str(d["channel_id"])) for d in dest_docs}

        sent_records: list[dict[str, Any]] = []
        total_success = 0
        total_failed = 0
        total_pin_ok = 0
        total_pin_failed = 0
        first_pin_err: str | None = None
        all_failed_ids: set[int] = set()
        first_err: str | None = None

        for dest_id in destinations:
            await _heartbeat(0)
            dest_title = dest_title_map.get(dest_id, str(dest_id))

            reserved_msgs: list[Any] = []
            for m in valid_msgs:
                if await self.db.reserve_sent_log(job_id, dest_id, int(m.id), worker_id=lease_owner_id):
                    reserved_msgs.append(m)
            if not reserved_msgs:
                sent_records.append({"dest_id": dest_id, "msg_ids": [], "clones": []})
                continue

            outcome = await self._copy_user_to_dest(
                job_id=job_id,
                client=client,
                source_id=source_id,
                dest_id=dest_id,
                dest_title=dest_title,
                valid_msgs=reserved_msgs,
                custom_caption=custom_caption,
                auto_pin=auto_pin,
                restricted=restricted,
                on_wait=_on_wait,
                on_heartbeat=_heartbeat,
                actor_name=actor_name,
                userbot_actor_id=userbot_actor_id,
            )

            # Advance clone heads so clones catch up & mirror in strict order
            if outcome.sent_msg_ids:
                await self.db.bump_clone_head(dest_id, max(outcome.sent_msg_ids))
                if self.clone_sync is not None:
                    self.clone_sync.wake()

            # Legacy test hook only if explicitly overridden on BackupService subclass
            mirrored_accounts: list[str] = []
            clone_records: list[dict[str, Any]] = []
            if type(self.backup_service).mirror_to_clones.__qualname__ != "BackupService.mirror_to_clones":
                mirror_results = await self.backup_service.mirror_to_clones(dest_id, outcome.sent_msg_ids)
                mirrored_accounts = [mr.account_name for mr in mirror_results if mr.msg_ids]
                clone_records = [
                    {"account_id": mr.account_id, "channel_id": mr.channel_id, "msg_ids": mr.msg_ids}
                    for mr in mirror_results
                    if mr.msg_ids
                ]

            sent_records.append({"dest_id": dest_id, "msg_ids": outcome.sent_msg_ids, "clones": clone_records})
            total_success += outcome.success_count
            total_failed += outcome.failed_count
            total_pin_ok += outcome.pin_ok
            total_pin_failed += outcome.pin_failed
            if outcome.pin_error and not first_pin_err:
                first_pin_err = outcome.pin_error
            all_failed_ids.update(outcome.failed_source_ids)
            if outcome.error_reason and not first_err:
                first_err = outcome.error_reason

            log_line = format_chunk_log_line(
                bot_name=actor_name,
                source_name=source_title,
                dest_name=dest_title,
                dest_id=dest_id,
                source_id=source_id,
                show_source_id=self.config.log_show_source_id,
                success_count=outcome.success_count,
                total_count=len(reserved_msgs),
                failed_count=outcome.failed_count,
                error_reason=outcome.error_reason,
                account_names=mirrored_accounts,
                sender=sender,
                pin_ok=outcome.pin_ok,
                pin_failed=outcome.pin_failed,
                pin_error=outcome.pin_error,
            )
            await self.logger_service.log_chunk(job_id, chunk["_id"], log_line)

        mark_failed = total_success == 0 and total_failed > 0
        ok_done = await self.db.complete_chunk(
            chunk["_id"],
            sent=sent_records,
            error=first_err,
            failed_msg_ids=sorted(all_failed_ids),
            mark_failed=mark_failed,
            pin_ok=total_pin_ok,
            pin_failed=total_pin_failed,
            pin_error=first_pin_err,
            worker_id=lease_owner_id,
        )
        if not ok_done:
            raise ChunkLeaseLost("Fenced complete_chunk rejected for sequential chunk")
        return total_success, total_failed

    async def _copy_user_to_dest(
        self,
        *,
        job_id: str,
        client: Client,
        source_id: int,
        dest_id: int,
        dest_title: str,
        valid_msgs: list[Any],
        custom_caption: str | None,
        auto_pin: bool,
        restricted: bool,
        on_wait: Any,
        on_heartbeat: Any,
        actor_name: str,
        userbot_actor_id: int | None,
    ) -> DestCopyOutcome:
        if restricted:
            return await self._copy_restricted_to_dest(
                job_id=job_id,
                client=client,
                dest_id=dest_id,
                dest_title=dest_title,
                valid_msgs=valid_msgs,
                custom_caption=custom_caption,
                auto_pin=auto_pin,
                on_wait=on_wait,
                on_heartbeat=on_heartbeat,
                actor_name=actor_name,
                userbot_actor_id=userbot_actor_id,
            )

        sent_ids: list[int] = []
        failed_ids: list[int] = []
        first_err: str | None = None
        pin_ok = 0
        pin_failed = 0
        pin_error: str | None = None
        groups = _group_messages_for_copy(valid_msgs)

        for grp in groups:
            if len(grp) > 1:
                try:
                    if userbot_actor_id is not None:
                        await self.userbot_limiter.wait_plain(userbot_actor_id)
                    await on_heartbeat()
                    sent_album = await with_flood_wait(
                        lambda g=grp: self._send_album_unit(
                            client=client,
                            source_id=source_id,
                            lane_id=dest_id,
                            grp=g,
                            custom_caption=custom_caption,
                        ),
                        on_wait=on_wait,
                        method="send_media_group",
                        chat_id=dest_id,
                        bot_name=actor_name,
                    )
                    sent_ids.extend(int(x.id) for x in sent_album if x is not None)
                    continue
                except ChunkLeaseLost:
                    raise
                except errors.ChatForwardsRestricted as exc:
                    for vm in grp:
                        await self.db.release_sent_log(job_id, dest_id, int(vm.id))
                    raise RestrictedSourceDetected(format_rpc_error(exc)) from exc
                except Exception:
                    pass

            for m in grp:
                try:
                    if userbot_actor_id is not None:
                        await self.userbot_limiter.wait_plain(userbot_actor_id)
                    await on_heartbeat()
                    sent = await with_flood_wait(
                        lambda msg=m: self._copy_single_message(
                            client=client,
                            source_id=source_id,
                            lane_id=dest_id,
                            msg=msg,
                            custom_caption=custom_caption,
                        ),
                        on_wait=on_wait,
                        method="copy_message",
                        chat_id=dest_id,
                        bot_name=actor_name,
                    )
                    await on_heartbeat()
                    if sent is not None:
                        sent_ids.append(int(sent.id))
                        if auto_pin and getattr(m, "text", None) and not getattr(m, "media", None):
                            ok_p, err_p = await pin_message_with_tracking(
                                client,
                                dest_id,
                                int(sent.id),
                                pin_limiter=self.pin_limiter,
                                on_wait=on_wait,
                                actor_name=actor_name,
                            )
                            await on_heartbeat()
                            if ok_p:
                                pin_ok += 1
                            else:
                                pin_failed += 1
                                if err_p and not pin_error:
                                    pin_error = err_p
                    else:
                        await self.db.release_sent_log(job_id, dest_id, int(m.id))
                        failed_ids.append(int(m.id))
                        first_err = first_err or "Empty copy response"
                except ChunkLeaseLost:
                    raise
                except errors.ChatForwardsRestricted as exc:
                    await self.db.release_sent_log(job_id, dest_id, int(m.id))
                    raise RestrictedSourceDetected(format_rpc_error(exc)) from exc
                except Exception as exc:
                    await self.db.release_sent_log(job_id, dest_id, int(m.id))
                    failed_ids.append(int(m.id))
                    first_err = first_err or format_rpc_error(exc)

        return DestCopyOutcome(
            dest_id=dest_id,
            dest_title=dest_title,
            sent_msg_ids=sent_ids,
            success_count=len(valid_msgs) - len(failed_ids),
            failed_count=len(failed_ids),
            failed_source_ids=failed_ids,
            error_reason=first_err,
            mirrored_accounts=[],
            clone_records=[],
            pin_ok=pin_ok,
            pin_failed=pin_failed,
            pin_error=pin_error,
        )

    async def _copy_restricted_to_dest(
        self,
        *,
        job_id: str,
        client: Client,
        dest_id: int,
        dest_title: str,
        valid_msgs: list[Any],
        custom_caption: str | None,
        auto_pin: bool,
        on_wait: Any,
        on_heartbeat: Any,
        actor_name: str = "-",
        userbot_actor_id: int | None = None,
    ) -> DestCopyOutcome:
        sent_ids: list[int] = []
        failed_ids: list[int] = []
        first_err: str | None = None
        pin_ok = 0
        pin_failed = 0
        pin_error: str | None = None
        dl_dir: Path = self.config.tmp_download_dir
        dl_dir.mkdir(parents=True, exist_ok=True)

        for m in valid_msgs:
            try:
                if getattr(m, "text", None) and not getattr(m, "media", None):
                    if userbot_actor_id is not None:
                        await self.userbot_limiter.wait_restricted(userbot_actor_id)
                    sent = await with_flood_wait(
                        lambda msg=m: client.send_message(
                            dest_id,
                            text=msg.text,
                            entities=getattr(msg, "entities", None),
                            link_preview_options=LinkPreviewOptions(
                                is_disabled=not bool(getattr(msg, "web_page", None))
                            ),
                        ),
                        on_wait=on_wait,
                        method="send_message",
                        chat_id=dest_id,
                        bot_name=actor_name,
                    )
                    await on_heartbeat()
                    if sent:
                        sent_ids.append(int(sent.id))
                        if auto_pin:
                            ok_p, err_p = await pin_message_with_tracking(
                                client,
                                dest_id,
                                int(sent.id),
                                pin_limiter=self.pin_limiter,
                                on_wait=on_wait,
                                actor_name=actor_name,
                            )
                            await on_heartbeat()
                            if ok_p:
                                pin_ok += 1
                            else:
                                pin_failed += 1
                                if err_p and not pin_error:
                                    pin_error = err_p
                    else:
                        await self.db.release_sent_log(job_id, dest_id, int(m.id))
                        failed_ids.append(int(m.id))
                        first_err = first_err or "Empty text send response"
                elif getattr(m, "media", None):
                    target_path = str(dl_dir / f"msg_{dest_id}_{m.id}")
                    downloaded = await with_flood_wait(
                        lambda msg=m, p=target_path: client.download_media(msg, file_name=p),
                        on_wait=on_wait,
                        method="download_media",
                        chat_id=dest_id,
                        bot_name=actor_name,
                    )
                    await on_heartbeat()
                    if not downloaded:
                        await self.db.release_sent_log(job_id, dest_id, int(m.id))
                        failed_ids.append(int(m.id))
                        first_err = first_err or "Media download returned empty"
                        continue
                    try:
                        if userbot_actor_id is not None:
                            await self.userbot_limiter.wait_restricted(userbot_actor_id)
                        cap_override = custom_caption if (custom_caption is not None and _is_captionable_media(m)) else None
                        sent = await reupload_downloaded_media(
                            client,
                            dest_id,
                            m,
                            str(downloaded),
                            caption_override=cap_override,
                            actor_name=actor_name,
                        )
                        await on_heartbeat()
                        if sent:
                            sent_ids.append(int(sent.id))
                        else:
                            await self.db.release_sent_log(job_id, dest_id, int(m.id))
                            failed_ids.append(int(m.id))
                            first_err = first_err or "Upload returned empty"
                    finally:
                        try:
                            os.remove(str(downloaded))
                        except OSError:
                            pass
                else:
                    await self.db.release_sent_log(job_id, dest_id, int(m.id))
                    failed_ids.append(int(m.id))
                    first_err = first_err or "Unsupported restricted message type"
            except ChunkLeaseLost:
                raise
            except Exception as exc:
                await self.db.release_sent_log(job_id, dest_id, int(m.id))
                failed_ids.append(int(m.id))
                first_err = first_err or format_rpc_error(exc)

            if userbot_actor_id is None:
                await asyncio.sleep(self.config.restricted_delay_seconds)

        return DestCopyOutcome(
            dest_id=dest_id,
            dest_title=dest_title,
            sent_msg_ids=sent_ids,
            success_count=len(valid_msgs) - len(failed_ids),
            failed_count=len(failed_ids),
            failed_source_ids=failed_ids,
            error_reason=first_err,
            mirrored_accounts=[],
            clone_records=[],
            pin_ok=pin_ok,
            pin_failed=pin_failed,
            pin_error=pin_error,
        )

    async def _handle_chunk_exception(
        self,
        chunk: dict[str, Any],
        exc: BaseException,
        bot_id: int | None,
    ) -> bool:
        err = format_rpc_error(exc)
        attempts = int(chunk.get("attempts", 1))
        lease_owner = bot_id if bot_id is not None else chunk.get("worker_id")
        chunk_range = f"{chunk.get('from_id')}-{chunk.get('to_id')}"
        if attempts >= self.config.max_chunk_attempts:
            return await self.db.complete_chunk(
                chunk["_id"],
                sent=[],
                error=err,
                failed_msg_ids=list(chunk.get("msg_ids") or []),
                mark_failed=True,
                worker_id=lease_owner,
            )
        await self.db.release_chunk_to_pending(
            chunk["_id"],
            error=err,
            worker_id=lease_owner,
            job_id=chunk["job_id"],
            chunk_range=chunk_range,
            reason=err,
        )
        return False

    async def _fail_remaining_chunks(self, job_id: str, reason: str) -> None:
        pending = await self.db._retry(
            "fail_remaining_chunks_find",
            lambda: self.db.chunks.find(
                {"job_id": job_id, "status": {"$in": ["pending", "claimed", "in_progress"]}}
            ).to_list(length=None),
        )
        for ch in pending:
            await self.db.complete_chunk(
                ch["_id"],
                sent=[],
                error=reason,
                failed_msg_ids=list(ch.get("msg_ids") or []),
                mark_failed=True,
            )
