"""Mongo-backed sequential channel creation queue with FloodWait & exponential backoff."""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import Any

from pyrogram import errors

from bot.config import Config
from bot.db import Database, utcnow
from bot.services.clients import UserSessionPool
from bot.services.promoter import PromoterService
from bot.utils.flood import extract_wait_seconds, format_rpc_error

log = logging.getLogger(__name__)


class ChannelQueueService:
    """Processes clone channel creation requests one account/channel at a time."""

    def __init__(
        self,
        config: Config,
        db: Database,
        user_sessions: UserSessionPool,
        promoter: PromoterService,
    ) -> None:
        self.config = config
        self.db = db
        self.user_sessions = user_sessions
        self.promoter = promoter
        self._wake_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._running = False
        self._process_lock = asyncio.Lock()

    async def start(self) -> None:
        """Reset interrupted 'creating' entries and launch the background queue worker."""
        await self.db.reset_stuck_channel_creations()
        self._running = True
        self._task = asyncio.create_task(self._worker_loop(), name="channel_creation_queue")
        self._wake_event.set()

    async def stop(self) -> None:
        """Stop the background queue worker cleanly."""
        self._running = False
        self._wake_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def trigger(self) -> None:
        """Wake the queue processor immediately after new items are enqueued."""
        self._wake_event.set()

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
        if count > 0:
            self.trigger()
        return count

    async def enqueue_for_destinations(self, channels: list[dict[str, Any]]) -> int:
        """Enqueue clone channels for newly added destinations across all saved backup accounts."""
        accounts = await self.db.list_accounts()
        if not accounts or not channels:
            return 0
        items: list[dict[str, Any]] = []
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
        count = await self.db.enqueue_channel_creations(items)
        if count > 0:
            self.trigger()
        return count

    async def process_one(self) -> bool:
        """Claim and execute one ready queue item. Returns True if an item was processed."""
        async with self._process_lock:
            item = await self.db.claim_next_channel_queue_item()
            if item is None:
                return False

            item_id = item["_id"]
            account_id = int(item["account_id"])
            dest_id = int(item["dest_channel_id"])
            title = str(item["channel_title"])
            attempts = int(item.get("attempts", 1))

            client = self.user_sessions.get_session(account_id)
            if client is None:
                err = f"User session {account_id} is not active"
                await self._handle_failure(item_id, attempts, err, flood_wait_s=0)
                return True

            try:
                created = await client.create_channel(title=title, description="")
                await self.db.set_channel_clone(dest_id, account_id, int(created.id))
                await self.db.mark_channel_queue_done(item_id, int(created.id))
                # Prepare backup account membership in the destination channel for batch mirroring.
                await self.promoter.ensure_session_joined_channel(client, dest_id)
                log.info(
                    "Created backup clone %s (%s) for destination %s in account %s",
                    created.id,
                    title,
                    dest_id,
                    account_id,
                )
            except (errors.FloodWait, errors.FloodPremiumWait, errors.Flood) as exc:
                wait_s = extract_wait_seconds(exc) or 5
                # Sleep exact FloodWait (+1s) before exponential backoff reschedule
                await asyncio.sleep(wait_s + 1)
                await self._handle_failure(
                    item_id,
                    attempts,
                    format_rpc_error(exc),
                    flood_wait_s=0,
                )
            except Exception as exc:
                await self._handle_failure(item_id, attempts, format_rpc_error(exc), flood_wait_s=0)

            return True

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

    async def _worker_loop(self) -> None:
        while self._running:
            try:
                processed = await self.process_one()
                if processed:
                    await asyncio.sleep(self.config.channel_create_delay_seconds)
                    continue
                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=10.0)
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.exception("Unexpected error in channel creation queue: %s", exc)
                await asyncio.sleep(5.0)
