"""Worker execution engine supporting Fast Mode, Ordered Mode, and Restricted Sequential Mode."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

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
from bot.utils.flood import (
    DestinationRateLimiter,
    extract_wait_seconds,
    format_rpc_error,
    pin_message_with_tracking,
    with_flood_wait,
)

log = logging.getLogger(__name__)


class RestrictedSourceDetected(Exception):
    """Raised when a source message/channel forbids forwarding and needs user-session re-upload."""


class WorkerSourceAccessError(Exception):
    """Raised when worker bots cannot read a private source channel."""


class ChunkLeaseLost(Exception):
    """Raised when a worker's fenced lease ownership on a chunk was reclaimed."""


@dataclass(slots=True)
class DestCopyOutcome:
    """Outcome of copying one chunk to a single destination channel."""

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
    """Group consecutive messages sharing a non-None media_group_id for album batching."""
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
    """In-memory job chunk counters and asyncio primitives avoiding Mongo polling chatter."""

    status: str
    pending: int
    in_progress: int
    done: int
    failed: int
    changed_event: asyncio.Event
    turn_condition: asyncio.Condition

    def wake(self) -> None:
        self.changed_event.set()

    async def notify_turn(self) -> None:
        async with self.turn_condition:
            self.turn_condition.notify_all()


class WorkerEngine:
    """Coordinates chunk distribution, Fast/Ordered cooldown rotation, and restricted execution."""

    def __init__(
        self,
        config: Config,
        db: Database,
        worker_pool: WorkerPool,
        user_sessions: UserSessionPool,
        backup_service: BackupService,
        logger_service: LogService,
    ) -> None:
        self.config = config
        self.db = db
        self.worker_pool = worker_pool
        self.user_sessions = user_sessions
        self.backup_service = backup_service
        self.logger_service = logger_service
        # Per-bot runtime cooldown deadline (monotonic / UTC) shared across modes
        self._bot_cooldowns: dict[int, datetime] = {}
        self._restricted_lock = asyncio.Lock()
        self._job_states: dict[str, _JobProgressState] = {}
        self.dest_limiter = DestinationRateLimiter(config.dest_rate_limit_seconds)
        self.pin_limiter = DestinationRateLimiter(config.pin_rate_limit_seconds)
        self.userbot_limiter = DestinationRateLimiter(config.userbot_send_interval)
        if hasattr(self.backup_service, "attach_worker_runtime"):
            self.backup_service.attach_worker_runtime(
                config=config,
                worker_pool=worker_pool,
                logger_service=logger_service,
                bot_cooldowns=self._bot_cooldowns,
                dest_limiter=self.dest_limiter,
                pin_limiter=self.pin_limiter,
            )

    def notify_job_status(self, job_id: str, status: str) -> None:
        """Update cached job status and wake waiting workers immediately (Pause/Cancel)."""
        st = self._job_states.get(job_id)
        if st is None:
            return
        st.status = status
        st.wake()
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(st.notify_turn())
        except RuntimeError:
            pass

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
            turn_condition=asyncio.Condition(),
        )
        self._job_states[job_id] = st
        return st

    def get_bot_cooldown_until(self, bot_id: int) -> datetime | None:
        """Return UTC timestamp until which bot_id must wait before taking another chunk."""
        return self._bot_cooldowns.get(int(bot_id))

    def set_bot_cooldown(self, bot_id: int, seconds: int | float) -> datetime:
        """Set bot_id's cooldown deadline to now + seconds."""
        until = utcnow() + timedelta(seconds=max(0.0, float(seconds)))
        self._bot_cooldowns[int(bot_id)] = until
        return until

    async def run_job(self, job_id: str) -> dict[str, Any] | None:
        """Execute a job until completion (switching paths if restricted source is detected)."""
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
                    await self.backup_service.wait_for_job_mirrors(job_id)
                    return await self._finalize_job(job_id)

                if job.get("use_user_reader"):
                    await self._run_user_reader_job(job, job_state)
                    job = await self.db.get_job(job_id)
                    if job is not None and job.get("is_restricted"):
                        continue
                    await self.backup_service.wait_for_job_mirrors(job_id)
                    return await self._finalize_job(job_id)

                mode = job.get("mode", "fast")
                try:
                    if mode == "ordered":
                        await self._run_ordered_mode(job, job_state)
                    else:
                        await self._run_fast_mode(job, job_state)
                    await self.backup_service.wait_for_job_mirrors(job_id)
                    return await self._finalize_job(job_id)
                except RestrictedSourceDetected:
                    log.info("Job %s detected restricted content; switching to sequential user session", job_id)
                    await self.db.set_job_restricted(job_id, True)
                    await self.db.reset_inflight_chunks_for_recovery(job_id)
                    continue
                except WorkerSourceAccessError:
                    log.info("Job %s workers lack private source access; switching to user session reader", job_id)
                    await self.db.set_job_use_user_reader(job_id, True)
                    await self.db.reset_inflight_chunks_for_recovery(job_id)
                    continue
        finally:
            self._job_states.pop(job_id, None)

    async def _finalize_job(self, job_id: str) -> dict[str, Any] | None:
        job = await self.db.get_job(job_id)
        if job is None or job.get("status") in ("cancelled", "paused"):
            return job
        counts = await self.db.get_job_chunk_counts(job_id)
        if counts.get("pending", 0) > 0 or counts.get("in_progress", 0) > 0:
            return job
        has_errors = counts.get("failed", 0) > 0 or counts.get("partial_failures", 0) > 0
        if counts.get("done", 0) == 0 and counts.get("failed", 0) > 0:
            final_status = "failed"
        elif has_errors:
            final_status = "completed_with_errors"
        else:
            final_status = "completed"
        return await self.db.finish_job(job_id, final_status)

    async def _sync_job_state(self, job_id: str, job_state: _JobProgressState) -> None:
        """Reconcile in-memory chunk counters with MongoDB after timeouts or empty claims."""
        counts = await self.db.get_job_chunk_counts(job_id)
        job_state.pending = int(counts.get("pending", 0))
        job_state.in_progress = int(counts.get("in_progress", 0))
        job_state.done = int(counts.get("done", 0))
        job_state.failed = int(counts.get("failed", 0))
        job_state.wake()

    # ------------------------------------------------------------------
    # FAST MODE (independent atomic claiming + independent 60s cooldowns)
    # ------------------------------------------------------------------
    async def _run_fast_mode(self, job: dict[str, Any], job_state: _JobProgressState) -> None:
        job_id = job["job_id"]
        destinations = [int(d) for d in (job.get("destinations") or [])]
        done_event = asyncio.Event()
        abort_exc: list[BaseException] = []
        worker_tasks: dict[int, asyncio.Task[None]] = {}

        async def _worker_loop(bot_id: int, bot_name: str) -> None:
            await self.db.ensure_job_worker(job_id, bot_id)
            while not done_event.is_set() and not abort_exc:
                if job_state.status != "running":
                    return
                bot_doc = await self.db.get_bot(bot_id)
                if not bot_doc or not bot_doc.get("enabled", True):
                    return
                client = self.worker_pool.get_client(bot_id)
                if client is None:
                    return

                # Independent per-worker cooldown (nobody waits on other workers)
                cd_until = self.get_bot_cooldown_until(bot_id)
                if cd_until is None:
                    jw = await self.db.get_job_worker(job_id, bot_id)
                    cd_until = jw.get("cooldown_until") if jw else None
                if cd_until is not None:
                    now = utcnow()
                    if cd_until.tzinfo is None:
                        cd_until = cd_until.replace(tzinfo=timezone.utc)
                    remaining = (cd_until - now).total_seconds()
                    if remaining > 0:
                        try:
                            await asyncio.wait_for(done_event.wait(), timeout=remaining)
                            return
                        except asyncio.TimeoutError:
                            pass

                if done_event.is_set() or abort_exc or job_state.status != "running":
                    return
                if job_state.pending <= 0 and job_state.in_progress <= 0:
                    await self._sync_job_state(job_id, job_state)
                    if job_state.pending <= 0 and job_state.in_progress <= 0:
                        done_event.set()
                        job_state.wake()
                        return

                # Wait per-destination pacing BEFORE claiming so chunk lease doesn't expire in queue
                for dest_id in destinations:
                    await self.dest_limiter.wait(dest_id)

                if done_event.is_set() or abort_exc or job_state.status != "running":
                    return

                lease_s = self.config.effective_chunk_lease_seconds
                chunk = await self.db.claim_next_pending_chunk(
                    job_id,
                    bot_id,
                    lease_seconds=lease_s,
                )
                if chunk is None:
                    await self._sync_job_state(job_id, job_state)
                    if job_state.pending <= 0 and job_state.in_progress <= 0:
                        done_event.set()
                        job_state.wake()
                        return
                    job_state.changed_event.clear()
                    try:
                        await asyncio.wait_for(job_state.changed_event.wait(), timeout=1.0)
                    except asyncio.TimeoutError:
                        pass
                    continue

                job_state.pending = max(0, job_state.pending - 1)
                job_state.in_progress += 1
                chunk_range = f"{chunk.get('from_id')}-{chunk.get('to_id')}"
                try:
                    sent_delta, failed_delta = await self._execute_chunk(
                        job=job,
                        chunk=chunk,
                        client=client,
                        actor_name=bot_name,
                        actor_bot_id=bot_id,
                        restricted=False,
                        pre_paced=True,
                    )
                    job_state.in_progress = max(0, job_state.in_progress - 1)
                    if sent_delta == 0 and failed_delta > 0:
                        job_state.failed += 1
                    else:
                        job_state.done += 1
                    job_state.wake()

                    cd_next = self.set_bot_cooldown(bot_id, self.config.effective_worker_cooldown)
                    await self.db.record_worker_result(
                        job_id,
                        bot_id,
                        sent_delta,
                        failed_delta,
                        cd_next,
                    )
                except ChunkLeaseLost as exc:
                    log.warning("[chunk_lease_lost] job=%s worker=%s range=%s (%s)", job_id, bot_id, chunk_range, exc)
                    await self._sync_job_state(job_id, job_state)
                except (RestrictedSourceDetected, WorkerSourceAccessError) as exc:
                    await self.db.release_chunk_to_pending(
                        chunk["_id"],
                        worker_id=bot_id,
                        job_id=job_id,
                        chunk_range=chunk_range,
                        reason="fallback_switch",
                    )
                    job_state.in_progress = max(0, job_state.in_progress - 1)
                    job_state.pending += 1
                    job_state.wake()
                    abort_exc.append(exc)
                    done_event.set()
                    return
                except MongoUnreachableError as exc:
                    job_state.in_progress = max(0, job_state.in_progress - 1)
                    job_state.pending += 1
                    job_state.wake()
                    abort_exc.append(exc)
                    done_event.set()
                    return
                except Exception as exc:
                    log.exception("Fast worker %s crashed on chunk %s: %s", bot_id, chunk.get("chunk_index"), exc)
                    try:
                        marked_failed = await self._handle_chunk_exception(chunk, exc, bot_id)
                        job_state.in_progress = max(0, job_state.in_progress - 1)
                        if marked_failed:
                            job_state.failed += 1
                        else:
                            job_state.pending += 1
                        job_state.wake()
                    except MongoUnreachableError as db_exc:
                        abort_exc.append(db_exc)
                        done_event.set()
                        return

        async def _spawn_enabled_workers() -> int:
            enabled = await self.db.list_bots(enabled_only=True)
            active_count = 0
            for b in enabled:
                bid = int(b["bot_id"])
                if self.worker_pool.get_client(bid) is None:
                    continue
                active_count += 1
                t = worker_tasks.get(bid)
                if t is None or t.done():
                    worker_tasks[bid] = asyncio.create_task(
                        _worker_loop(bid, b.get("name") or f"Bot {bid}"),
                        name=f"fast_worker_{job_id}_{bid}",
                    )
            return active_count

        await _spawn_enabled_workers()

        graceful_stop = False
        try:
            while not abort_exc:
                if job_state.status != "running":
                    graceful_stop = True
                    done_event.set()
                    break

                if done_event.is_set() or (job_state.pending <= 0 and job_state.in_progress <= 0):
                    await self._sync_job_state(job_id, job_state)
                    if job_state.pending <= 0 and job_state.in_progress <= 0:
                        done_event.set()
                        break
                    done_event.clear()

                if job_state.in_progress > 0:
                    reclaimed = await self.db.release_expired_leases(job_id)
                    if reclaimed > 0:
                        await self._sync_job_state(job_id, job_state)

                active = await _spawn_enabled_workers()
                if active == 0 and job_state.in_progress <= 0:
                    await self._sync_job_state(job_id, job_state)
                    if job_state.in_progress <= 0:
                        await self._fail_remaining_chunks(job_id, "No enabled worker bots available")
                        job_state.pending = 0
                        done_event.set()
                        break

                job_state.changed_event.clear()
                lease_s = self.config.effective_chunk_lease_seconds
                wait_timeout = min(5.0, max(1.0, float(lease_s) / 2.0))
                try:
                    await asyncio.wait_for(job_state.changed_event.wait(), timeout=wait_timeout)
                except asyncio.TimeoutError:
                    pass
        finally:
            done_event.set()
            if worker_tasks:
                if graceful_stop:
                    await asyncio.gather(*worker_tasks.values(), return_exceptions=True)
                else:
                    for task in worker_tasks.values():
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*worker_tasks.values(), return_exceptions=True)

        if abort_exc:
            raise abort_exc[0]

    # ------------------------------------------------------------------
    # ORDERED MODE (strict clockwise rotation with turn_ptr & lease timeout)
    # ------------------------------------------------------------------
    async def _run_ordered_mode(self, job: dict[str, Any], job_state: _JobProgressState) -> None:
        job_id = job["job_id"]
        turn_ptr = int(job.get("turn_ptr", 0))
        destinations = [int(d) for d in (job.get("destinations") or [])]

        while True:
            if job_state.status != "running":
                return

            if job_state.pending <= 0 and job_state.in_progress <= 0:
                return

            if job_state.in_progress > 0:
                reclaimed = await self.db.release_expired_leases(job_id)
                if reclaimed > 0:
                    await self._sync_job_state(job_id, job_state)

            enabled = [
                b for b in await self.db.list_bots(enabled_only=True)
                if self.worker_pool.get_client(int(b["bot_id"])) is not None
            ]
            if not enabled:
                await self._fail_remaining_chunks(job_id, "No enabled worker bots available")
                return

            turn_ptr = turn_ptr % len(enabled)
            bot_doc = enabled[turn_ptr]
            bot_id = int(bot_doc["bot_id"])
            bot_name = bot_doc.get("name") or f"Bot {bot_id}"
            client = self.worker_pool.get_client(bot_id)
            if client is None:
                turn_ptr = (turn_ptr + 1) % len(enabled)
                await self.db.set_turn_ptr(job_id, turn_ptr)
                continue

            await self.db.ensure_job_worker(job_id, bot_id)

            # Wait until THIS worker's cooldown is over (strict: turn AND cooldown over) using Condition
            cd_until = self.get_bot_cooldown_until(bot_id)
            if cd_until is None:
                jw = await self.db.get_job_worker(job_id, bot_id)
                cd_until = jw.get("cooldown_until") if jw else None
            if cd_until is not None:
                if cd_until.tzinfo is None:
                    cd_until = cd_until.replace(tzinfo=timezone.utc)
                remaining = (cd_until - utcnow()).total_seconds()
                if remaining > 0:
                    async with job_state.turn_condition:
                        try:
                            await asyncio.wait_for(
                                job_state.turn_condition.wait_for(lambda: job_state.status != "running"),
                                timeout=remaining,
                            )
                            return
                        except asyncio.TimeoutError:
                            pass

            if job_state.status != "running":
                return

            b_check = await self.db.get_bot(bot_id)
            if not b_check or not b_check.get("enabled", True):
                turn_ptr = (turn_ptr + 1) % len(enabled)
                await self.db.set_turn_ptr(job_id, turn_ptr)
                continue

            # Respect per-destination minimum spacing BEFORE starting the turn lease timer
            for dest_id in destinations:
                await self.dest_limiter.wait(dest_id)

            if job_state.status != "running":
                return

            lease_s = self.config.effective_chunk_lease_seconds
            chunk = await self.db.claim_next_pending_chunk(
                job_id,
                bot_id,
                lease_seconds=lease_s,
            )
            if chunk is None:
                await self._sync_job_state(job_id, job_state)
                if job_state.pending <= 0 and job_state.in_progress <= 0:
                    return
                async with job_state.turn_condition:
                    try:
                        await asyncio.wait_for(job_state.turn_condition.wait(), timeout=1.0)
                    except asyncio.TimeoutError:
                        pass
                continue

            job_state.pending = max(0, job_state.pending - 1)
            job_state.in_progress += 1
            next_ptr = (turn_ptr + 1) % len(enabled)
            chunk_range = f"{chunk.get('from_id')}-{chunk.get('to_id')}"

            try:
                sent_delta, failed_delta = await asyncio.wait_for(
                    self._execute_chunk(
                        job=job,
                        chunk=chunk,
                        client=client,
                        actor_name=bot_name,
                        actor_bot_id=bot_id,
                        restricted=False,
                        pre_paced=True,
                    ),
                    timeout=float(lease_s),
                )
                job_state.in_progress = max(0, job_state.in_progress - 1)
                if sent_delta == 0 and failed_delta > 0:
                    job_state.failed += 1
                else:
                    job_state.done += 1

                cd_next = self.set_bot_cooldown(bot_id, self.config.effective_worker_cooldown)
                await self.db.record_worker_result(job_id, bot_id, sent_delta, failed_delta, cd_next)
                turn_ptr = next_ptr
                await self.db.set_turn_ptr(job_id, turn_ptr)
                await job_state.notify_turn()
            except ChunkLeaseLost as exc:
                log.warning("[chunk_lease_lost] ordered job=%s worker=%s range=%s (%s)", job_id, bot_id, chunk_range, exc)
                await self._sync_job_state(job_id, job_state)
                turn_ptr = next_ptr
                await self.db.set_turn_ptr(job_id, turn_ptr)
                await job_state.notify_turn()
            except (RestrictedSourceDetected, WorkerSourceAccessError):
                await self.db.release_chunk_to_pending(
                    chunk["_id"],
                    worker_id=bot_id,
                    job_id=job_id,
                    chunk_range=chunk_range,
                    reason="fallback_switch",
                )
                job_state.in_progress = max(0, job_state.in_progress - 1)
                job_state.pending += 1
                raise
            except MongoUnreachableError:
                job_state.in_progress = max(0, job_state.in_progress - 1)
                job_state.pending += 1
                raise
            except asyncio.TimeoutError:
                log.warning(
                    "Ordered worker %s timed out after %ss on chunk %s; skipping turn and releasing chunk",
                    bot_id,
                    lease_s,
                    chunk_range,
                )
                await self.db.release_chunk_to_pending(
                    chunk["_id"],
                    error="Worker turn lease timeout",
                    worker_id=bot_id,
                    job_id=job_id,
                    chunk_range=chunk_range,
                    reason="turn_timeout",
                )
                job_state.in_progress = max(0, job_state.in_progress - 1)
                job_state.pending += 1
                turn_ptr = next_ptr
                await self.db.set_turn_ptr(job_id, turn_ptr)
                await job_state.notify_turn()
            except Exception as exc:
                log.warning(
                    "Ordered worker %s crashed on chunk %s: %s; skipping turn",
                    bot_id,
                    chunk_range,
                    exc,
                )
                wait_s = extract_wait_seconds(exc)
                if wait_s is not None:
                    self.set_bot_cooldown(bot_id, wait_s + 1)
                await self.db.release_chunk_to_pending(
                    chunk["_id"],
                    error=format_rpc_error(exc),
                    worker_id=bot_id,
                    job_id=job_id,
                    chunk_range=chunk_range,
                    reason="worker_error",
                )
                job_state.in_progress = max(0, job_state.in_progress - 1)
                job_state.pending += 1
                turn_ptr = next_ptr
                await self.db.set_turn_ptr(job_id, turn_ptr)
                await job_state.notify_turn()

    # ------------------------------------------------------------------
    # RESTRICTED & USER-SESSION READER SEQUENTIAL EXECUTION
    # ------------------------------------------------------------------
    async def _run_restricted_job(self, job: dict[str, Any], job_state: _JobProgressState) -> None:
        await self._run_sequential_user_job(job, job_state, restricted=True)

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
        if sender == "userbot":
            chosen_acc = job.get("account_id")
            if chosen_acc is not None:
                user_client = self.user_sessions.get_session(int(chosen_acc))
            else:
                user_client = self.user_sessions.get_owner_session() or self.user_sessions.get_primary_session()
        else:
            chosen_acc = job.get("account_id")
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
                await self._execute_chunk(
                    job=job,
                    chunk=chunk,
                    client=user_client,
                    actor_name=actor_name,
                    actor_bot_id=None,
                    restricted=restricted,
                    sender=sender,
                    userbot_actor_id=actor_id if sender == "userbot" else None,
                    pre_paced=(sender == "userbot"),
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

    # ------------------------------------------------------------------
    # CHUNK EXECUTION & COPY LOGIC
    # ------------------------------------------------------------------
    async def _execute_chunk(
        self,
        *,
        job: dict[str, Any],
        chunk: dict[str, Any],
        client: Client,
        actor_name: str,
        actor_bot_id: int | None,
        restricted: bool,
        pre_paced: bool = False,
        sender: str | None = None,
        userbot_actor_id: int | None = None,
    ) -> tuple[int, int]:
        """Copy one chunk of message IDs to all destinations and queue worker mirroring."""
        job_id = job["job_id"]
        source_id = int(job["source"])
        source_title = job.get("source_title") or str(source_id)
        effective_sender = sender or str(job.get("sender") or "bots")
        msg_ids: list[int] = [int(i) for i in (chunk.get("msg_ids") or [])]
        destinations: list[int] = [int(d) for d in (job.get("destinations") or [])]
        custom_caption: str | None = job.get("caption")
        auto_pin: bool = bool(job.get("auto_pin", False))
        lease_owner_id: int | None = actor_bot_id if actor_bot_id is not None else chunk.get("worker_id")
        lease_s = self.config.effective_chunk_lease_seconds

        async def _heartbeat(extra_s: int = 0) -> None:
            if lease_owner_id is not None:
                ok = await self.db.renew_chunk_lease(
                    chunk["_id"],
                    int(lease_owner_id),
                    lease_s + max(0, int(extra_s)),
                )
                if not ok:
                    raise ChunkLeaseLost(
                        f"Lease lost for worker={lease_owner_id} chunk={chunk.get('from_id')}-{chunk.get('to_id')}"
                    )
            else:
                await self.db.refresh_chunk_lease(chunk["_id"], lease_s + max(0, int(extra_s)))

        async def _refresh_lease(sleep_s: int) -> None:
            await _heartbeat(sleep_s)

        try:
            fetched = await with_flood_wait(
                lambda: client.get_messages(source_id, msg_ids),
                on_wait=_refresh_lease,
                method="get_messages",
                chat_id=source_id,
                bot_name=actor_name,
            )
        except (errors.ChannelPrivate, errors.ChannelInvalid, errors.PeerIdInvalid, errors.ChatAdminRequired) as exc:
            if actor_bot_id is not None and await self.user_sessions.find_session_for_chat(source_id) is not None:
                raise WorkerSourceAccessError(format_rpc_error(exc)) from exc
            raise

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
                raise ChunkLeaseLost(f"Fenced complete_chunk failed on empty chunk {chunk.get('from_id')}-{chunk.get('to_id')}")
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
        text_flags = [
            bool(getattr(m, "text", None) and not getattr(m, "media", None))
            for m in valid_msgs
        ]

        for dest_id in destinations:
            if not pre_paced:
                await self.dest_limiter.wait(dest_id)
            await _heartbeat(0)
            dest_title = dest_title_map.get(dest_id, str(dest_id))

            # Atomic sent_log idempotency reservation BEFORE copying each message
            reserved_msgs: list[Any] = []
            for m in valid_msgs:
                if await self.db.reserve_sent_log(job_id, dest_id, int(m.id), worker_id=lease_owner_id):
                    reserved_msgs.append(m)
                else:
                    log.info(
                        "[sent_log_skip] job=%s dest=%s msg=%s already reserved/sent",
                        job_id,
                        dest_id,
                        m.id,
                    )

            if not reserved_msgs:
                sent_records.append({"dest_id": dest_id, "msg_ids": [], "clones": []})
                continue

            outcome = await self._copy_to_destination(
                job_id=job_id,
                client=client,
                source_id=source_id,
                dest_id=dest_id,
                dest_title=dest_title,
                valid_msgs=reserved_msgs,
                custom_caption=custom_caption,
                auto_pin=auto_pin,
                restricted=restricted,
                on_wait=_refresh_lease,
                on_heartbeat=_heartbeat,
                actor_name=actor_name,
                userbot_actor_id=userbot_actor_id,
            )

            # Enqueue worker-based mirroring from destination into active backup clone channels
            dest_text_flags = [
                bool(getattr(m, "text", None) and not getattr(m, "media", None))
                for m in reserved_msgs
            ]
            if type(self.backup_service).mirror_to_clones.__qualname__ != "BackupService.mirror_to_clones":
                mirror_results = await self.backup_service.mirror_to_clones(dest_id, outcome.sent_msg_ids)
                mirrored_accounts = [mr.account_name for mr in mirror_results if mr.msg_ids]
                clone_records = [
                    {"account_id": mr.account_id, "channel_id": mr.channel_id, "msg_ids": mr.msg_ids}
                    for mr in mirror_results
                    if mr.msg_ids
                ]
            else:
                mirror_results = await self.backup_service.enqueue_mirror_work(
                    job=job,
                    dest_id=dest_id,
                    dest_title=dest_title,
                    sent_msg_ids=outcome.sent_msg_ids,
                    text_flags=dest_text_flags[: len(outcome.sent_msg_ids)],
                    chunk_id=chunk["_id"],
                    chunk_index=int(chunk.get("chunk_index", 0)),
                )
                mirrored_accounts = [mr.account_name for mr in mirror_results if mr.msg_ids]
                clone_records = []

            sent_records.append(
                {
                    "dest_id": dest_id,
                    "msg_ids": outcome.sent_msg_ids,
                    "clones": clone_records,
                }
            )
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
                sender=effective_sender,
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
            raise ChunkLeaseLost(
                f"Fenced complete_chunk rejected for worker={lease_owner_id} range={chunk.get('from_id')}-{chunk.get('to_id')}"
            )
        return total_success, total_failed

    async def _copy_to_destination(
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
        actor_name: str = "-",
        userbot_actor_id: int | None = None,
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

        if custom_caption is None:
            try:
                if userbot_actor_id is not None:
                    await self.userbot_limiter.wait(userbot_actor_id)
                copied = await with_flood_wait(
                    lambda: client.forward_messages(
                        chat_id=dest_id,
                        from_chat_id=source_id,
                        message_ids=[int(m.id) for m in valid_msgs],
                        hide_sender_name=True,
                    ),
                    on_wait=on_wait,
                    method="forward_messages",
                    chat_id=dest_id,
                    bot_name=actor_name,
                )
                await on_heartbeat()
                sent_list = copied if isinstance(copied, list) else ([copied] if copied else [])
                sent_ids = [int(m.id) for m in sent_list if m is not None]
                pin_ok = 0
                pin_failed = 0
                pin_error: str | None = None
                if auto_pin and len(sent_list) == len(valid_msgs):
                    to_pin = [
                        sent_m
                        for orig_m, sent_m in zip(valid_msgs, sent_list)
                        if sent_m is not None
                        and (
                            (getattr(orig_m, "text", None) and not getattr(orig_m, "media", None))
                            or (getattr(sent_m, "text", None) and not getattr(sent_m, "media", None))
                        )
                    ]
                    if to_pin and on_wait is not None:
                        await on_wait(max(30, len(to_pin) * (int(self.pin_limiter.min_interval_seconds) + 2) * 4))
                    for sent_m in to_pin:
                        ok_p, err_p = await pin_message_with_tracking(
                            client,
                            dest_id,
                            int(sent_m.id),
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
                return DestCopyOutcome(
                    dest_id=dest_id,
                    dest_title=dest_title,
                    sent_msg_ids=sent_ids,
                    success_count=len(sent_ids),
                    failed_count=max(0, len(valid_msgs) - len(sent_ids)),
                    failed_source_ids=[],
                    error_reason=None,
                    mirrored_accounts=[],
                    clone_records=[],
                    pin_ok=pin_ok,
                    pin_failed=pin_failed,
                    pin_error=pin_error,
                )
            except ChunkLeaseLost:
                raise
            except errors.ChatForwardsRestricted as exc:
                for vm in valid_msgs:
                    await self.db.release_sent_log(job_id, dest_id, int(vm.id))
                raise RestrictedSourceDetected(format_rpc_error(exc)) from exc
            except Exception as batch_exc:
                log.debug(
                    "Batch forward_messages failed for dest %s (%s); falling back to per-item copy",
                    dest_id,
                    format_rpc_error(batch_exc),
                )

        return await self._copy_grouped_items(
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

    async def _copy_grouped_items(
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
        groups = _group_messages_for_copy(valid_msgs)

        for grp in groups:
            if len(grp) > 1:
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
                    try:
                        if userbot_actor_id is not None:
                            await self.userbot_limiter.wait(userbot_actor_id)
                        sent_album = await with_flood_wait(
                            lambda items=media_items: client.send_media_group(dest_id, media=items),
                            on_wait=on_wait,
                            method="send_media_group",
                            chat_id=dest_id,
                            bot_name=actor_name,
                        )
                        await on_heartbeat()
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
                        await self.userbot_limiter.wait(userbot_actor_id)
                    if custom_caption is not None and _is_captionable_media(m):
                        sent = await with_flood_wait(
                            lambda msg=m: msg.copy(
                                dest_id,
                                caption=custom_caption,
                                parse_mode=enums.ParseMode.HTML,
                            ),
                            on_wait=on_wait,
                            method="copy_message",
                            chat_id=dest_id,
                            bot_name=actor_name,
                        )
                    else:
                        sent = await with_flood_wait(
                            lambda msg=m: msg.copy(dest_id),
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

        success_count = len(valid_msgs) - len(failed_ids)
        return DestCopyOutcome(
            dest_id=dest_id,
            dest_title=dest_title,
            sent_msg_ids=sent_ids,
            success_count=success_count,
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
                        await self.userbot_limiter.wait(userbot_actor_id)
                    sent = await with_flood_wait(
                        lambda msg=m: client.send_message(
                            dest_id,
                            text=msg.text,
                            entities=getattr(msg, "entities", None),
                            link_preview_options=LinkPreviewOptions(is_disabled=not bool(getattr(msg, "web_page", None))),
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
                    # Download does NOT trigger the Userbot 60s send limiter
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
                        # Re-upload counts as a send call for the Userbot 60s limiter
                        if userbot_actor_id is not None:
                            await self.userbot_limiter.wait(userbot_actor_id)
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

        success_count = len(valid_msgs) - len(failed_ids)
        return DestCopyOutcome(
            dest_id=dest_id,
            dest_title=dest_title,
            sent_msg_ids=sent_ids,
            success_count=success_count,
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
        """Handle chunk failure; returns True if permanently marked failed, False if released to pending."""
        err = format_rpc_error(exc)
        attempts = int(chunk.get("attempts", 1))
        lease_owner = bot_id if bot_id is not None else chunk.get("worker_id")
        chunk_range = f"{chunk.get('from_id')}-{chunk.get('to_id')}"
        if attempts >= self.config.max_chunk_attempts:
            ok = await self.db.complete_chunk(
                chunk["_id"],
                sent=[],
                error=err,
                failed_msg_ids=list(chunk.get("msg_ids") or []),
                mark_failed=True,
                worker_id=lease_owner,
            )
            if ok and bot_id is not None:
                await self.db.record_worker_result(
                    chunk["job_id"],
                    bot_id,
                    0,
                    len(chunk.get("msg_ids") or []),
                    self.set_bot_cooldown(bot_id, self.config.effective_worker_cooldown),
                )
            return ok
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
