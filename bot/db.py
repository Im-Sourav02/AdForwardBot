"""Async MongoDB repository backed by Motor."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Any, TypeVar
from uuid import uuid4

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase
from pymongo import ASCENDING, ReturnDocument, UpdateOne
from pymongo.errors import (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    ServerSelectionTimeoutError,
)

log = logging.getLogger(__name__)

T = TypeVar("T")

_TRANSIENT_MONGO_ERRORS = (
    AutoReconnect,
    NetworkTimeout,
    ServerSelectionTimeoutError,
    ConnectionFailure,
)


class MongoUnreachableError(RuntimeError):
    """Raised when MongoDB remains unreachable after the transient retry budget expires."""


async def mongo_retry(
    op_name: str,
    coro_factory: Callable[[], Awaitable[T]],
    *,
    max_total_seconds: float = 300.0,
    base_delay: float = 1.0,
    max_delay: float = 30.0,
) -> T:
    """Retry transient MongoDB failures with exponential backoff up to max_total_seconds."""
    start = time.monotonic()
    delay = max(0.01, float(base_delay))
    attempt = 0
    while True:
        try:
            return await coro_factory()
        except _TRANSIENT_MONGO_ERRORS as exc:
            attempt += 1
            elapsed = time.monotonic() - start
            if elapsed >= max_total_seconds:
                log.error(
                    "MongoDB operation %s failed after %.1fs (%s retries): %s",
                    op_name,
                    elapsed,
                    attempt - 1,
                    exc,
                )
                raise MongoUnreachableError(
                    f"MongoDB unreachable during {op_name} after {elapsed:.1f}s: {exc}"
                ) from exc
            sleep_for = min(delay, max(0.01, max_total_seconds - elapsed))
            log.warning(
                "MongoDB transient error during %s (%s); retrying in %.1fs (attempt %s)",
                op_name,
                exc.__class__.__name__,
                sleep_for,
                attempt,
            )
            await asyncio.sleep(sleep_for)
            delay = min(max_delay, delay * 2.0)


def utcnow() -> datetime:
    """Return timezone-aware UTC timestamp."""
    return datetime.now(timezone.utc)


def new_job_id() -> str:
    """Generate a compact 12-hex-char job identifier safe for 64-byte callback_data."""
    return uuid4().hex[:12]


class Database:
    """Async MongoDB access layer encapsulating all collections and atomic operations."""

    def __init__(
        self,
        db: AsyncIOMotorDatabase,
        client: AsyncIOMotorClient | None = None,
        *,
        retry_budget_seconds: float = 300.0,
        retry_base_delay: float = 1.0,
    ) -> None:
        self.db = db
        self.client = client
        self._retry_budget_seconds = retry_budget_seconds
        self._retry_base_delay = retry_base_delay

        # Persistent collections
        self.admins = db["admins"]
        self.bots = db["bots"]
        self.channels = db["channels"]
        self.accounts = db["accounts"]
        self.settings = db["settings"]

        # Job-scoped collections
        self.jobs = db["jobs"]
        self.chunks = db["chunks"]
        self.job_workers = db["job_workers"]
        self.logs = db["logs"]
        self.channel_queue = db["channel_queue"]

    async def _retry(self, op_name: str, coro_factory: Callable[[], Awaitable[T]]) -> T:
        """Execute a Mongo operation through the central transient-error retry wrapper."""
        return await mongo_retry(
            op_name,
            coro_factory,
            max_total_seconds=self._retry_budget_seconds,
            base_delay=self._retry_base_delay,
        )

    @classmethod
    def connect(cls, mongo_uri: str, db_name: str = "advanced_forward_bot") -> Database:
        """Create a Database instance connected to MongoDB via Motor with production timeouts."""
        client = AsyncIOMotorClient(
            mongo_uri,
            tz_aware=True,
            serverSelectionTimeoutMS=30000,
            connectTimeoutMS=20000,
            socketTimeoutMS=60000,
            retryReads=True,
            retryWrites=True,
            maxPoolSize=20,
        )
        return cls(client[db_name], client=client)

    async def ping(self) -> None:
        """Verify MongoDB reachability using admin ping."""
        if self.client is not None:
            await self.client.admin.command("ping")
        else:
            await self.db.command("ping")

    async def close(self) -> None:
        """Close the underlying Motor client if managed by this instance."""
        if self.client is not None:
            self.client.close()

    async def ensure_indexes(self) -> None:
        """Create required indexes across all collections."""
        await self.admins.create_index([("user_id", ASCENDING)], unique=True)
        await self.bots.create_index([("bot_id", ASCENDING)], unique=True)
        await self.channels.create_index([("channel_id", ASCENDING)], unique=True)
        await self.accounts.create_index([("user_id", ASCENDING)], unique=True)

        await self.jobs.create_index([("status", ASCENDING)])
        await self.jobs.create_index([("status", ASCENDING), ("created_at", ASCENDING)])
        await self.jobs.create_index([("queue_order", ASCENDING)], unique=True)
        await self.jobs.create_index([("job_id", ASCENDING)], unique=True)

        await self.chunks.create_index([("job_id", ASCENDING), ("status", ASCENDING)])
        await self.chunks.create_index([("job_id", ASCENDING), ("chunk_index", ASCENDING)])

        await self.job_workers.create_index(
            [("job_id", ASCENDING), ("bot_id", ASCENDING)],
            unique=True,
        )
        await self.logs.create_index([("job_id", ASCENDING), ("ts", ASCENDING)])
        await self.channel_queue.create_index([("status", ASCENDING), ("created_at", ASCENDING)])

    async def bootstrap(self, owner_id: int, owner_name: str = "Owner") -> None:
        """Initialize required indexes, owner admin entry, and default settings."""
        await self.ensure_indexes()
        await self.admins.update_one(
            {"user_id": int(owner_id)},
            {
                "$setOnInsert": {
                    "user_id": int(owner_id),
                    "name": owner_name,
                    "role": "owner",
                }
            },
            upsert=True,
        )
        await self.settings.update_one(
            {"_id": "global"},
            {
                "$setOnInsert": {
                    "_id": "global",
                    "caption": None,
                    "auto_pin": False,
                }
            },
            upsert=True,
        )

    # ------------------------------------------------------------------
    # Admins
    # ------------------------------------------------------------------
    async def is_admin(self, user_id: int) -> bool:
        """Return True if user_id exists in the admins collection."""
        doc = await self.admins.find_one({"user_id": int(user_id)}, {"_id": 1})
        return doc is not None

    async def get_admin(self, user_id: int) -> dict[str, Any] | None:
        """Fetch an admin document by user_id."""
        return await self.admins.find_one({"user_id": int(user_id)})

    async def list_admins_page(
        self,
        page: int,
        page_size: int = 8,
    ) -> tuple[list[dict[str, Any]], int, int, int]:
        """Return (admins_on_page, clamped_page, total_pages, total_count)."""
        all_admins = await self.admins.find({}).sort("user_id", ASCENDING).to_list(length=None)
        all_admins.sort(key=lambda d: (0 if d.get("role") == "owner" else 1, int(d["user_id"])))
        total = len(all_admins)
        total_pages = max(1, (total + page_size - 1) // page_size)
        clamped = max(0, min(page, total_pages - 1))
        start = clamped * page_size
        return all_admins[start : start + page_size], clamped, total_pages, total

    async def add_admin(
        self,
        user_id: int,
        name: str,
        added_by: int,
        role: str = "admin",
    ) -> dict[str, Any]:
        """Insert a new admin into the admins collection."""
        doc: dict[str, Any] = {
            "user_id": int(user_id),
            "name": name,
            "role": role,
            "added_by": int(added_by),
            "added_at": utcnow(),
        }
        await self.admins.insert_one(doc)
        return doc

    async def delete_admin(self, user_id: int) -> bool:
        """Remove an admin from the admins collection. Returns True if removed."""
        res = await self.admins.delete_one({"user_id": int(user_id)})
        return int(res.deleted_count) > 0

    async def update_admin_name(self, user_id: int, name: str) -> None:
        """Update an admin's display name (used when resolving previously 'Unknown' admins)."""
        await self.admins.update_one(
            {"user_id": int(user_id)},
            {"$set": {"name": name}},
        )

    # ------------------------------------------------------------------
    # Settings
    # ------------------------------------------------------------------
    async def get_settings(self) -> dict[str, Any]:
        """Return the global settings document, creating defaults if missing."""
        doc = await self.settings.find_one({"_id": "global"})
        if doc is None:
            doc = {"_id": "global", "caption": None, "auto_pin": False}
            await self.settings.insert_one(doc)
        return doc

    async def set_caption(self, caption: str | None) -> dict[str, Any]:
        """Update or clear the global custom caption."""
        doc = await self.settings.find_one_and_update(
            {"_id": "global"},
            {"$set": {"caption": caption}, "$setOnInsert": {"auto_pin": False}},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        return doc

    async def toggle_auto_pin(self) -> bool:
        """Atomically flip settings.auto_pin and return the new boolean value."""
        current = await self.get_settings()
        new_value = not bool(current.get("auto_pin", False))
        await self.settings.update_one(
            {"_id": "global"},
            {"$set": {"auto_pin": new_value}},
            upsert=True,
        )
        return new_value

    # ------------------------------------------------------------------
    # Destination Channels
    # ------------------------------------------------------------------
    async def bulk_upsert_channels(self, items: list[dict[str, Any]]) -> tuple[int, int]:
        """Bulk save destination channels. Returns (newly_inserted_count, total_processed)."""
        if not items:
            return 0, 0

        existing_ids = {
            doc["channel_id"]
            async for doc in self.channels.find(
                {"channel_id": {"$in": [int(it["channel_id"]) for it in items]}},
                {"channel_id": 1},
            )
        }
        new_docs: list[dict[str, Any]] = []
        update_ops: list[UpdateOne] = []
        update_items: list[tuple[int, dict[str, Any]]] = []
        seen: set[int] = set()
        for item in items:
            cid = int(item["channel_id"])
            if cid in seen:
                continue
            seen.add(cid)
            if cid not in existing_ids:
                new_docs.append(
                    {
                        "channel_id": cid,
                        "title": item["title"],
                        "type": item.get("type", "channel"),
                        "clones": dict(item.get("clones", {})),
                    }
                )
            else:
                update_items.append((cid, item))
                update_ops.append(
                    UpdateOne(
                        {"channel_id": cid},
                        {
                            "$set": {
                                "title": item["title"],
                                "type": item.get("type", "channel"),
                            }
                        },
                    )
                )

        if new_docs:
            await self.channels.insert_many(new_docs, ordered=False)
        if update_ops:
            try:
                await self.channels.bulk_write(update_ops, ordered=False)
            except TypeError:
                # mongomock < 4.3 does not accept pymongo 4.11's `sort` kwarg in bulk_write
                for cid, item in update_items:
                    await self.channels.update_one(
                        {"channel_id": cid},
                        {"$set": {"title": item["title"], "type": item.get("type", "channel")}},
                    )
        return len(new_docs), len(seen)

    async def list_channels(self) -> list[dict[str, Any]]:
        """Return all saved destination channels sorted by title."""
        cursor = self.channels.find({}).sort("title", ASCENDING)
        return await cursor.to_list(length=None)

    async def list_channels_page(self, page: int, page_size: int = 8) -> tuple[list[dict[str, Any]], int, int]:
        """Return (channels_on_page, clamped_page, total_pages)."""
        total = await self.channels.count_documents({})
        total_pages = max(1, (total + page_size - 1) // page_size)
        clamped = max(0, min(page, total_pages - 1))
        cursor = (
            self.channels.find({})
            .sort("title", ASCENDING)
            .skip(clamped * page_size)
            .limit(page_size)
        )
        items = await cursor.to_list(length=page_size)
        return items, clamped, total_pages

    async def get_channel(self, channel_id: int) -> dict[str, Any] | None:
        """Fetch a destination channel by Telegram channel_id."""
        return await self.channels.find_one({"channel_id": int(channel_id)})

    async def get_channels_by_ids(self, channel_ids: list[int]) -> list[dict[str, Any]]:
        """Fetch multiple saved destination channels preserving requested IDs."""
        if not channel_ids:
            return []
        docs = await self._retry(
            "get_channels_by_ids",
            lambda: self.channels.find(
                {"channel_id": {"$in": [int(c) for c in channel_ids]}}
            ).to_list(length=None),
        )
        by_id = {int(d["channel_id"]): d for d in docs}
        return [by_id[int(cid)] for cid in channel_ids if int(cid) in by_id]

    async def set_channel_clone(self, dest_channel_id: int, account_id: int, clone_channel_id: int) -> None:
        """Store backup clone channel mapping under channels.clones.<account_id>."""
        await self.channels.update_one(
            {"channel_id": int(dest_channel_id)},
            {"$set": {f"clones.{int(account_id)}": int(clone_channel_id)}},
        )

    async def delete_channel(self, channel_id: int) -> None:
        """Disconnect a destination channel from MongoDB and pending clone queues."""
        cid = int(channel_id)
        await self.channels.delete_one({"channel_id": cid})
        await self.bots.update_many({}, {"$pull": {"admin_in": cid}})
        await self.channel_queue.delete_many(
            {"dest_channel_id": cid, "status": {"$in": ["pending", "failed"]}}
        )

    # ------------------------------------------------------------------
    # Worker Bots
    # ------------------------------------------------------------------
    async def upsert_bot(
        self,
        bot_id: int,
        username: str | None,
        name: str,
        token_enc: str,
        role: str = "worker",
        enabled: bool = True,
    ) -> dict[str, Any]:
        """Insert or update a worker bot document."""
        doc = await self.bots.find_one_and_update(
            {"bot_id": int(bot_id)},
            {
                "$set": {
                    "username": username or "",
                    "name": name,
                    "token_enc": token_enc,
                    "role": role,
                    "enabled": enabled,
                },
                "$setOnInsert": {
                    "bot_id": int(bot_id),
                    "admin_in": [],
                },
            },
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        return doc

    async def list_bots(self, enabled_only: bool = False) -> list[dict[str, Any]]:
        """List registered worker bots sorted by bot_id."""
        query: dict[str, Any] = {"enabled": True} if enabled_only else {}
        return await self._retry(
            "list_bots",
            lambda: self.bots.find(query).sort("bot_id", ASCENDING).to_list(length=None),
        )

    async def get_bot(self, bot_id: int) -> dict[str, Any] | None:
        """Fetch a bot document by bot_id."""
        return await self._retry("get_bot", lambda: self.bots.find_one({"bot_id": int(bot_id)}))

    async def toggle_bot_enabled(self, bot_id: int) -> bool | None:
        """Flip a bot's enabled flag and return the new state, or None if not found."""
        bot = await self.get_bot(bot_id)
        if bot is None:
            return None
        new_state = not bool(bot.get("enabled", True))
        await self.bots.update_one(
            {"bot_id": int(bot_id)},
            {"$set": {"enabled": new_state}},
        )
        return new_state

    async def update_bot_admin_channels(self, bot_id: int, admin_in: list[int]) -> None:
        """Replace a bot's admin_in channel ID list."""
        await self.bots.update_one(
            {"bot_id": int(bot_id)},
            {"$set": {"admin_in": sorted({int(c) for c in admin_in})}},
        )

    async def add_bot_admin_channel(self, bot_id: int, channel_id: int) -> None:
        """Add a channel_id to bot.admin_in."""
        await self.bots.update_one(
            {"bot_id": int(bot_id)},
            {"$addToSet": {"admin_in": int(channel_id)}},
        )

    async def delete_bot(self, bot_id: int) -> None:
        """Delete a bot from the bots collection."""
        await self.bots.delete_one({"bot_id": int(bot_id)})

    # ------------------------------------------------------------------
    # Backup / User Accounts & Main Session
    # ------------------------------------------------------------------
    async def upsert_account(
        self,
        user_id: int,
        name: str,
        session_enc: str,
        username: str | None = None,
        role: str = "backup",
        phone_masked: str | None = None,
    ) -> dict[str, Any]:
        """Store or update an encrypted Telegram user session account."""
        set_fields: dict[str, Any] = {
            "name": name,
            "session_enc": session_enc,
            "username": username or "",
            "role": role,
            "updated_at": utcnow(),
        }
        if phone_masked is not None:
            set_fields["phone_masked"] = phone_masked
        doc = await self.accounts.find_one_and_update(
            {"user_id": int(user_id)},
            {
                "$set": set_fields,
                "$setOnInsert": {
                    "user_id": int(user_id),
                    "created_at": utcnow(),
                },
            },
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        return doc

    async def upsert_main_account(
        self,
        user_id: int,
        name: str,
        session_enc: str,
        username: str | None = None,
        phone_masked: str | None = None,
    ) -> dict[str, Any]:
        """Save or replace the main user session account (role='main')."""
        await self.accounts.delete_many({"role": "main", "user_id": {"$ne": int(user_id)}})
        return await self.upsert_account(
            user_id=user_id,
            name=name,
            session_enc=session_enc,
            username=username,
            role="main",
            phone_masked=phone_masked,
        )

    async def get_main_account(self) -> dict[str, Any] | None:
        """Fetch the primary setup user session (role='main')."""
        return await self.accounts.find_one({"role": "main"})

    async def list_accounts(self) -> list[dict[str, Any]]:
        """Return backup user accounts (excluding role='main') sorted by user_id."""
        return await self.accounts.find({"role": {"$ne": "main"}}).sort("user_id", ASCENDING).to_list(length=None)

    async def list_all_accounts(self) -> list[dict[str, Any]]:
        """Return all stored user accounts (main and backup)."""
        return await self.accounts.find({}).sort("user_id", ASCENDING).to_list(length=None)

    async def get_account(self, user_id: int) -> dict[str, Any] | None:
        """Fetch a user account by user_id."""
        return await self.accounts.find_one({"user_id": int(user_id)})

    # ------------------------------------------------------------------
    # Running-Job Safety Guards
    # ------------------------------------------------------------------
    async def is_channel_used_by_running_job(self, channel_id: int) -> bool:
        """Return True if any running job targets channel_id."""
        doc = await self.jobs.find_one(
            {"status": "running", "destinations": int(channel_id)},
            {"_id": 1},
        )
        return doc is not None

    async def is_bot_used_by_running_job(self, bot_id: int) -> bool:
        """Return True if any running job is active and uses bot_id (or has enabled worker)."""
        running_jobs = await self.jobs.find({"status": "running"}, {"job_id": 1, "is_restricted": 1}).to_list(length=None)
        non_restricted_ids = [j["job_id"] for j in running_jobs if not j.get("is_restricted")]
        if not non_restricted_ids:
            return False
        jw = await self.job_workers.find_one(
            {"job_id": {"$in": non_restricted_ids}, "bot_id": int(bot_id)},
            {"_id": 1},
        )
        if jw is not None:
            return True
        bot = await self.get_bot(bot_id)
        return bool(bot and bot.get("enabled", True))

    # ------------------------------------------------------------------
    # Jobs & Chunks
    # ------------------------------------------------------------------
    async def _next_job_order(self) -> int:
        """Atomically allocate a unique monotonic job ordering number."""
        doc = await self.db["counters"].find_one_and_update(
            {"_id": "job_order"},
            {"$inc": {"seq": 1}},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        return int(doc["seq"])

    async def create_job_with_chunks(
        self,
        *,
        owner_id: int,
        source: int,
        source_title: str,
        first_id: int,
        last_id: int,
        destinations: list[int],
        mode: str,
        caption: str | None,
        auto_pin: bool,
        is_restricted: bool,
        chunk_size: int = 10,
        completion_chat_id: int | None = None,
        use_user_reader: bool = False,
        status: str = "running",
        source_username: str | None = None,
    ) -> dict[str, Any]:
        """Create a job document and insert all message chunks into MongoDB."""
        low, high = min(first_id, last_id), max(first_id, last_id)
        job_id = new_job_id()
        now = utcnow()
        queue_order = await self._next_job_order()
        position = (
            await self.jobs.count_documents({"status": "queued"}) + 1
            if status == "queued"
            else 0
        )

        chunk_docs: list[dict[str, Any]] = []
        idx = 0
        for start in range(low, high + 1, chunk_size):
            end = min(start + chunk_size - 1, high)
            chunk_docs.append(
                {
                    "job_id": job_id,
                    "chunk_index": idx,
                    "from_id": start,
                    "to_id": end,
                    "msg_ids": list(range(start, end + 1)),
                    "status": "pending",
                    "worker_id": None,
                    "lease_until": None,
                    "attempts": 0,
                    "error": None,
                    "failed_msg_ids": [],
                    "sent": [],
                    "updated_at": now,
                }
            )
            idx += 1

        job_doc: dict[str, Any] = {
            "job_id": job_id,
            "owner_id": int(owner_id),
            "source": int(source),
            "source_title": source_title,
            "source_username": source_username or "",
            "first_id": low,
            "last_id": high,
            "destinations": [int(d) for d in destinations],
            "mode": mode,
            "caption": caption,
            "auto_pin": bool(auto_pin),
            "is_restricted": bool(is_restricted),
            "use_user_reader": bool(use_user_reader),
            "status": status,
            "queue_order": queue_order,
            "position": position,
            "created_at": now,
            "turn_ptr": 0,
            "total_chunks": len(chunk_docs),
            "started_at": now if status == "running" else None,
            "finished_at": None,
            "pause_reason": None,
            "delete_selection": {"details": False, "messages": False, "source": False},
            "completion_chat_id": completion_chat_id or int(owner_id),
            "completion_msg_id": None,
            "start_chat_id": completion_chat_id or int(owner_id),
            "start_msg_id": None,
        }

        await self.jobs.insert_one(job_doc)
        if chunk_docs:
            await self.chunks.insert_many(chunk_docs)
        return job_doc

    async def get_running_job(self) -> dict[str, Any] | None:
        """Return the currently running forward job, or None."""
        return await self._retry("get_running_job", lambda: self.jobs.find_one({"status": "running"}))

    async def count_queued_jobs(self) -> int:
        """Count jobs currently waiting in queued state."""
        return await self._retry("count_queued_jobs", lambda: self.jobs.count_documents({"status": "queued"}))

    async def list_active_queue_jobs(self) -> list[dict[str, Any]]:
        """Return all running, queued, and paused jobs ordered with running first, then queue_order."""
        docs = await self._retry(
            "list_active_queue_jobs",
            lambda: self.jobs.find({"status": {"$in": ["running", "queued", "paused"]}}).to_list(length=None),
        )
        docs.sort(
            key=lambda d: (
                0 if d.get("status") == "running" else 1,
                int(d.get("queue_order", 0)),
            )
        )
        return docs

    async def list_queue_page(self, page: int, page_size: int = 8) -> tuple[list[dict[str, Any]], int, int, int]:
        """Return (jobs_on_page, clamped_page, total_pages, total_count)."""
        all_docs = await self.list_active_queue_jobs()
        total = len(all_docs)
        total_pages = max(1, (total + page_size - 1) // page_size)
        clamped = max(0, min(page, total_pages - 1))
        start = clamped * page_size
        return all_docs[start : start + page_size], clamped, total_pages, total

    async def claim_next_queued_job(self) -> dict[str, Any] | None:
        """Atomically promote the oldest queued job to running (if none is running)."""
        if await self.get_running_job() is not None:
            return None
        now = utcnow()
        doc = await self._retry(
            "claim_next_queued_job",
            lambda: self.jobs.find_one_and_update(
                {"status": "queued"},
                {"$set": {"status": "running", "started_at": now, "position": 0, "pause_reason": None}},
                sort=[("queue_order", ASCENDING), ("created_at", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            ),
        )
        if doc is not None:
            await self.recompute_queue_positions()
        return doc

    async def recompute_queue_positions(self) -> None:
        """Update 1-based position field on all remaining queued jobs."""
        queued = await self._retry(
            "recompute_queue_positions_find",
            lambda: self.jobs.find({"status": "queued"})
            .sort([("queue_order", ASCENDING), ("created_at", ASCENDING)])
            .to_list(length=None),
        )
        for pos, doc in enumerate(queued, start=1):
            await self._retry(
                "recompute_queue_positions_update",
                lambda d=doc, p=pos: self.jobs.update_one({"_id": d["_id"]}, {"$set": {"position": p}}),
            )

    async def pause_job(self, job_id: str, reason: str = "user") -> dict[str, Any] | None:
        """Mark a running or queued job as paused with reason ('user' or 'db_unreachable')."""
        return await self._retry(
            "pause_job",
            lambda: self.jobs.find_one_and_update(
                {"job_id": job_id, "status": {"$in": ["running", "queued"]}},
                {"$set": {"status": "paused", "pause_reason": reason}},
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def resume_paused_job(self, job_id: str) -> dict[str, Any] | None:
        """Return a paused job to 'queued' at its original queue_order and reset inflight chunks."""
        await self.reset_inflight_chunks_for_recovery(job_id)
        doc = await self._retry(
            "resume_paused_job",
            lambda: self.jobs.find_one_and_update(
                {"job_id": job_id, "status": "paused"},
                {"$set": {"status": "queued", "pause_reason": None}},
                return_document=ReturnDocument.AFTER,
            ),
        )
        if doc is not None:
            await self.recompute_queue_positions()
        return doc

    async def list_db_paused_jobs(self) -> list[dict[str, Any]]:
        """Return all jobs paused due to db_unreachable sorted by queue_order."""
        return await self._retry(
            "list_db_paused_jobs",
            lambda: self.jobs.find({"status": "paused", "pause_reason": "db_unreachable"})
            .sort("queue_order", ASCENDING)
            .to_list(length=None),
        )

    async def clear_queued_jobs(self) -> int:
        """Delete ONLY queued (waiting) jobs and their chunks; leave running/paused jobs untouched."""
        queued = await self._retry(
            "clear_queued_jobs_find",
            lambda: self.jobs.find({"status": "queued"}, {"job_id": 1}).to_list(length=None),
        )
        if not queued:
            return 0
        q_ids = [j["job_id"] for j in queued]
        await self._retry("clear_queued_chunks", lambda: self.chunks.delete_many({"job_id": {"$in": q_ids}}))
        res = await self._retry(
            "clear_queued_jobs_del",
            lambda: self.jobs.delete_many({"job_id": {"$in": q_ids}, "status": "queued"}),
        )
        return int(res.deleted_count)

    async def set_job_start_message(self, job_id: str, chat_id: int, msg_id: int) -> None:
        """Record the 'Forward Job Started' message coordinates for Cancel button cleanup."""
        await self._retry(
            "set_job_start_message",
            lambda: self.jobs.update_one(
                {"job_id": job_id},
                {"$set": {"start_chat_id": int(chat_id), "start_msg_id": int(msg_id)}},
            ),
        )

    async def cancel_job(self, job_id: str) -> dict[str, Any] | None:
        """Mark a running or paused job cancelled and cancel pending chunks."""
        now = utcnow()
        job = await self._retry(
            "cancel_job",
            lambda: self.jobs.find_one_and_update(
                {"job_id": job_id, "status": {"$in": ["running", "paused"]}},
                {"$set": {"status": "cancelled", "finished_at": now, "turn_ptr": 0, "pause_reason": None}},
                return_document=ReturnDocument.AFTER,
            ),
        )
        if job is None:
            return None
        await self._retry(
            "cancel_pending_chunks",
            lambda: self.chunks.update_many(
                {"job_id": job_id, "status": "pending"},
                {"$set": {"status": "cancelled", "worker_id": None, "lease_until": None, "updated_at": now}},
            ),
        )
        return job

    async def get_job(self, job_id: str) -> dict[str, Any] | None:
        """Fetch a job document by job_id."""
        return await self._retry("get_job", lambda: self.jobs.find_one({"job_id": job_id}))

    async def list_running_jobs(self) -> list[dict[str, Any]]:
        """Return all jobs currently marked status='running'."""
        return await self._retry(
            "list_running_jobs",
            lambda: self.jobs.find({"status": "running"}).sort("started_at", ASCENDING).to_list(length=None),
        )

    async def set_job_restricted(self, job_id: str, is_restricted: bool = True) -> None:
        """Flag a job as restricted-source so it uses user-session download/re-upload."""
        await self._retry(
            "set_job_restricted",
            lambda: self.jobs.update_one({"job_id": job_id}, {"$set": {"is_restricted": is_restricted}}),
        )

    async def set_job_use_user_reader(self, job_id: str, use_user_reader: bool = True) -> None:
        """Flag a job to read via user session fallback."""
        await self._retry(
            "set_job_use_user_reader",
            lambda: self.jobs.update_one({"job_id": job_id}, {"$set": {"use_user_reader": use_user_reader}}),
        )

    async def finish_job(self, job_id: str, status: str) -> dict[str, Any] | None:
        """Mark a job as finished with finished_at timestamp."""
        return await self._retry(
            "finish_job",
            lambda: self.jobs.find_one_and_update(
                {"job_id": job_id},
                {"$set": {"status": status, "finished_at": utcnow(), "pause_reason": None}},
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def set_job_completion_message(self, job_id: str, chat_id: int, msg_id: int) -> None:
        """Record the completion message ID for edits/deletion tracking."""
        await self._retry(
            "set_job_completion_message",
            lambda: self.jobs.update_one(
                {"job_id": job_id},
                {"$set": {"completion_chat_id": int(chat_id), "completion_msg_id": int(msg_id)}},
            ),
        )

    async def toggle_job_delete_selection(self, job_id: str, field: str) -> dict[str, bool] | None:
        """Toggle delete_selection.{details|messages|source} and return updated selection dict."""
        if field not in ("details", "messages", "source"):
            raise ValueError(f"Invalid delete_selection field: {field}")
        job = await self.get_job(job_id)
        if job is None:
            return None
        sel = dict(job.get("delete_selection") or {"details": False, "messages": False, "source": False})
        sel.setdefault("details", False)
        sel.setdefault("messages", False)
        sel.setdefault("source", False)
        sel[field] = not bool(sel.get(field, False))
        await self._retry(
            "toggle_job_delete_selection",
            lambda: self.jobs.update_one({"job_id": job_id}, {"$set": {"delete_selection": sel}}),
        )
        return sel

    async def claim_next_pending_chunk(
        self,
        job_id: str,
        worker_id: int,
        lease_seconds: int = 30,
    ) -> dict[str, Any] | None:
        """Atomically claim the next pending chunk (find_one_and_update on status=pending)."""
        return await self._retry(
            "claim_next_pending_chunk",
            lambda: self.chunks.find_one_and_update(
                {"job_id": job_id, "status": "pending"},
                {
                    "$set": {
                        "status": "in_progress",
                        "worker_id": int(worker_id),
                        "lease_until": utcnow() + timedelta(seconds=lease_seconds),
                        "updated_at": utcnow(),
                    },
                    "$inc": {"attempts": 1},
                },
                sort=[("chunk_index", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def refresh_chunk_lease(self, chunk_id: Any, lease_seconds: int = 30) -> None:
        """Extend lease_until while a worker sleeps during FloodWait or uploads."""
        await self._retry(
            "refresh_chunk_lease",
            lambda: self.chunks.update_one(
                {"_id": chunk_id, "status": "in_progress"},
                {"$set": {"lease_until": utcnow() + timedelta(seconds=lease_seconds), "updated_at": utcnow()}},
            ),
        )

    async def complete_chunk(
        self,
        chunk_id: Any,
        sent: list[dict[str, Any]],
        error: str | None = None,
        failed_msg_ids: list[int] | None = None,
        mark_failed: bool = False,
    ) -> None:
        """Mark a chunk as done (or failed) and store sent message IDs."""
        status = "failed" if mark_failed else "done"
        await self._retry(
            "complete_chunk",
            lambda: self.chunks.update_one(
                {"_id": chunk_id},
                {
                    "$set": {
                        "status": status,
                        "lease_until": None,
                        "sent": sent,
                        "error": error,
                        "failed_msg_ids": list(failed_msg_ids or []),
                        "updated_at": utcnow(),
                    }
                },
            ),
        )

    async def release_chunk_to_pending(self, chunk_id: Any, error: str | None = None) -> None:
        """Return an in_progress chunk back to pending (e.g. on lease timeout or crash)."""
        update: dict[str, Any] = {
            "status": "pending",
            "worker_id": None,
            "lease_until": None,
            "updated_at": utcnow(),
        }
        if error is not None:
            update["error"] = error
        await self._retry(
            "release_chunk_to_pending",
            lambda: self.chunks.update_one({"_id": chunk_id}, {"$set": update}),
        )

    async def release_expired_leases(self, job_id: str) -> int:
        """Reclaim any chunks in_progress whose lease_until has expired."""
        now = utcnow()
        res = await self._retry(
            "release_expired_leases",
            lambda: self.chunks.update_many(
                {
                    "job_id": job_id,
                    "status": "in_progress",
                    "lease_until": {"$lt": now},
                },
                {
                    "$set": {
                        "status": "pending",
                        "worker_id": None,
                        "lease_until": None,
                        "updated_at": now,
                    }
                },
            ),
        )
        return int(res.modified_count)

    async def reset_inflight_chunks_for_recovery(self, job_id: str) -> int:
        """Reset all in_progress chunks of an interrupted job back to pending on startup."""
        res = await self._retry(
            "reset_inflight_chunks_for_recovery",
            lambda: self.chunks.update_many(
                {"job_id": job_id, "status": "in_progress"},
                {
                    "$set": {
                        "status": "pending",
                        "worker_id": None,
                        "lease_until": None,
                        "updated_at": utcnow(),
                    }
                },
            ),
        )
        return int(res.modified_count)

    async def set_turn_ptr(self, job_id: str, turn_ptr: int) -> None:
        """Persist the ordered-mode clockwise turn pointer on the job."""
        await self._retry(
            "set_turn_ptr",
            lambda: self.jobs.update_one({"job_id": job_id}, {"$set": {"turn_ptr": int(turn_ptr)}}),
        )

    async def get_job_chunk_counts(self, job_id: str) -> dict[str, int]:
        """Return counts of pending, in_progress, done, failed, and cancelled chunks for a job."""
        docs = await self._retry(
            "get_job_chunk_counts",
            lambda: self.chunks.find(
                {"job_id": job_id},
                {"status": 1, "failed_msg_ids": 1},
            ).to_list(length=None),
        )
        counts = {
            "pending": 0,
            "in_progress": 0,
            "done": 0,
            "failed": 0,
            "cancelled": 0,
            "partial_failures": 0,
        }
        for d in docs:
            st = d.get("status", "pending")
            counts[st] = counts.get(st, 0) + 1
            if d.get("failed_msg_ids"):
                counts["partial_failures"] += 1
        return counts

    async def get_job_chunks(self, job_id: str) -> list[dict[str, Any]]:
        """Return all chunks for a job ordered by chunk_index."""
        return await self._retry(
            "get_job_chunks",
            lambda: self.chunks.find({"job_id": job_id}).sort("chunk_index", ASCENDING).to_list(length=None),
        )

    async def get_completed_source_msg_ids(self, job_id: str) -> list[int]:
        """Return original source message IDs whose chunks completed for ALL destinations."""
        job = await self.get_job(job_id)
        if job is None:
            return []
        dest_count = len(job.get("destinations") or [])
        chunks = await self.get_job_chunks(job_id)
        seen: set[int] = set()
        result: list[int] = []
        for ch in chunks:
            if ch.get("status") != "done":
                continue
            sent_entries = ch.get("sent") or []
            if dest_count > 0 and len(sent_entries) < dest_count:
                continue
            failed_set = {int(fid) for fid in (ch.get("failed_msg_ids") or [])}
            for mid in ch.get("msg_ids") or []:
                m_int = int(mid)
                if m_int not in failed_set and m_int not in seen:
                    seen.add(m_int)
                    result.append(m_int)
        return result

    async def count_job_forwarded_messages(self, job_id: str) -> int:
        """Count total forwarded message IDs stored across chunks of job_id."""
        chunks = await self.get_job_chunks(job_id)
        total = 0
        for ch in chunks:
            for s in ch.get("sent") or []:
                total += len(s.get("msg_ids") or [])
        return total

    async def prepare_retry_failed_chunks(self, job_id: str) -> int:
        """Reset failed or partially-failed chunks to pending for retry without duplicating sent ones."""
        chunks = await self.chunks.find(
            {
                "job_id": job_id,
                "$or": [
                    {"status": "failed"},
                    {"failed_msg_ids.0": {"$exists": True}},
                ],
            }
        ).to_list(length=None)
        requeued = 0
        now = utcnow()
        for ch in chunks:
            retry_ids = ch.get("failed_msg_ids") or ch.get("msg_ids") or []
            if not retry_ids:
                continue
            await self.chunks.update_one(
                {"_id": ch["_id"]},
                {
                    "$set": {
                        "msg_ids": list(retry_ids),
                        "failed_msg_ids": [],
                        "status": "pending",
                        "worker_id": None,
                        "lease_until": None,
                        "attempts": 0,
                        "error": None,
                        "updated_at": now,
                    }
                },
            )
            requeued += 1
        if requeued > 0:
            await self.jobs.update_one(
                {"job_id": job_id},
                {"$set": {"status": "running", "finished_at": None}},
            )
        return requeued

    async def delete_job_details(self, job_id: str) -> None:
        """Delete job-scoped records ONLY: chunks, logs, job_workers, jobs."""
        await self.chunks.delete_many({"job_id": job_id})
        await self.logs.delete_many({"job_id": job_id})
        await self.job_workers.delete_many({"job_id": job_id})
        await self.jobs.delete_one({"job_id": job_id})

    # ------------------------------------------------------------------
    # Job Workers
    # ------------------------------------------------------------------
    async def ensure_job_worker(self, job_id: str, bot_id: int) -> dict[str, Any]:
        """Ensure a job_workers document exists for (job_id, bot_id)."""
        return await self._retry(
            "ensure_job_worker",
            lambda: self.job_workers.find_one_and_update(
                {"job_id": job_id, "bot_id": int(bot_id)},
                {
                    "$setOnInsert": {
                        "job_id": job_id,
                        "bot_id": int(bot_id),
                        "sent": 0,
                        "failed": 0,
                        "cooldown_until": None,
                    }
                },
                upsert=True,
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def record_worker_result(
        self,
        job_id: str,
        bot_id: int,
        sent_delta: int,
        failed_delta: int,
        cooldown_until: datetime | None,
    ) -> None:
        """Increment worker sent/failed counters and set cooldown_until."""
        await self._retry(
            "record_worker_result",
            lambda: self.job_workers.update_one(
                {"job_id": job_id, "bot_id": int(bot_id)},
                {
                    "$inc": {"sent": int(sent_delta), "failed": int(failed_delta)},
                    "$set": {"cooldown_until": cooldown_until},
                },
                upsert=True,
            ),
        )

    async def get_job_worker(self, job_id: str, bot_id: int) -> dict[str, Any] | None:
        """Return job_workers record for a given job and bot."""
        return await self._retry(
            "get_job_worker",
            lambda: self.job_workers.find_one({"job_id": job_id, "bot_id": int(bot_id)}),
        )

    # ------------------------------------------------------------------
    # Logs
    # ------------------------------------------------------------------
    async def insert_log(self, job_id: str, chunk_id: Any, text: str) -> None:
        """Persist a formatted log line in MongoDB."""
        await self._retry(
            "insert_log",
            lambda: self.logs.insert_one(
                {
                    "job_id": job_id,
                    "chunk_id": chunk_id,
                    "text": text,
                    "ts": utcnow(),
                }
            ),
        )

    # ------------------------------------------------------------------
    # Channel Creation Queue
    # ------------------------------------------------------------------
    async def enqueue_channel_creations(self, items: list[dict[str, Any]]) -> int:
        """Enqueue clone channel creation requests if not already pending/creating/done."""
        inserted = 0
        now = utcnow()
        for item in items:
            account_id = int(item["account_id"])
            dest_channel_id = int(item["dest_channel_id"])
            existing = await self.channel_queue.find_one(
                {
                    "account_id": account_id,
                    "dest_channel_id": dest_channel_id,
                    "status": {"$in": ["pending", "creating", "done"]},
                },
                {"_id": 1},
            )
            if existing is not None:
                continue
            await self.channel_queue.insert_one(
                {
                    "channel_title": item["channel_title"],
                    "account_id": account_id,
                    "dest_channel_id": dest_channel_id,
                    "status": "pending",
                    "attempts": 0,
                    "next_retry_at": None,
                    "created_channel_id": None,
                    "error": None,
                    "created_at": now,
                    "updated_at": now,
                }
            )
            inserted += 1
        return inserted

    async def reset_stuck_channel_creations(self) -> int:
        """Reset any creating items back to pending on container restart."""
        res = await self.channel_queue.update_many(
            {"status": "creating"},
            {"$set": {"status": "pending", "updated_at": utcnow()}},
        )
        return int(res.modified_count)

    async def claim_next_channel_queue_item(self) -> dict[str, Any] | None:
        """Claim the next ready pending item from channel_queue."""
        return await self._retry(
            "claim_next_channel_queue_item",
            lambda: self.channel_queue.find_one_and_update(
                {
                    "status": "pending",
                    "$or": [
                        {"next_retry_at": None},
                        {"next_retry_at": {"$lte": utcnow()}},
                    ],
                },
                {
                    "$set": {"status": "creating", "updated_at": utcnow()},
                    "$inc": {"attempts": 1},
                },
                sort=[("created_at", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def mark_channel_queue_done(self, item_id: Any, created_channel_id: int) -> None:
        """Mark a channel creation task as done."""
        await self._retry(
            "mark_channel_queue_done",
            lambda: self.channel_queue.update_one(
                {"_id": item_id},
                {
                    "$set": {
                        "status": "done",
                        "created_channel_id": int(created_channel_id),
                        "error": None,
                        "updated_at": utcnow(),
                    }
                },
            ),
        )

    async def reschedule_channel_queue_item(
        self,
        item_id: Any,
        retry_at: datetime,
        error: str,
    ) -> None:
        """Return a channel queue item to pending with next_retry_at backoff."""
        await self._retry(
            "reschedule_channel_queue_item",
            lambda: self.channel_queue.update_one(
                {"_id": item_id},
                {
                    "$set": {
                        "status": "pending",
                        "next_retry_at": retry_at,
                        "error": error,
                        "updated_at": utcnow(),
                    }
                },
            ),
        )

    async def mark_channel_queue_failed(self, item_id: Any, error: str) -> None:
        """Mark a channel queue item as permanently failed after max attempts."""
        await self._retry(
            "mark_channel_queue_failed",
            lambda: self.channel_queue.update_one(
                {"_id": item_id},
                {
                    "$set": {
                        "status": "failed",
                        "error": error,
                        "updated_at": utcnow(),
                    }
                },
            ),
        )

    async def count_pending_channel_queue(self) -> int:
        """Count pending or creating channel queue tasks."""
        return await self.channel_queue.count_documents({"status": {"$in": ["pending", "creating"]}})
