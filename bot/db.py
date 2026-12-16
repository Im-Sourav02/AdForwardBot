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
    DuplicateKeyError,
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

        # Job-scoped & adaptive lane collections
        self.jobs = db["jobs"]
        self.chunks = db["chunks"]
        self.lane_chunks = db["lane_chunks"]
        self.job_workers = db["job_workers"]
        self.logs = db["logs"]
        self.sent_log = db["sent_log"]
        self.channel_queue = db["channel_queue"]
        self.account_tasks = db["account_tasks"]
        self.mirror_queue = db["mirror_queue"]
        self.clone_links = db["clone_links"]
        self.chat_rates = db["chat_rates"]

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
        await self.accounts.create_index([("role", ASCENDING)])

        await self.jobs.create_index([("status", ASCENDING)])
        await self.jobs.create_index([("status", ASCENDING), ("created_at", ASCENDING)])
        await self.jobs.create_index([("slot", ASCENDING), ("status", ASCENDING), ("created_at", ASCENDING)])
        await self.jobs.create_index([("queue_order", ASCENDING)], unique=True)
        await self.jobs.create_index([("job_id", ASCENDING)], unique=True)

        await self.chunks.create_index([("job_id", ASCENDING), ("status", ASCENDING)])
        await self.chunks.create_index([("job_id", ASCENDING), ("chunk_index", ASCENDING)])
        await self.lane_chunks.create_index(
            [("job_id", ASCENDING), ("lane_id", ASCENDING), ("status", ASCENDING), ("from_id", ASCENDING)]
        )
        await self.clone_links.create_index([("account_id", ASCENDING)])
        await self.clone_links.create_index([("clone_job", ASCENDING)])
        try:
            cl_idx = await self.clone_links.index_information()
            existing_cid_idx = cl_idx.get("clone_channel_id_1")
            if existing_cid_idx and not existing_cid_idx.get("sparse"):
                await self.clone_links.drop_index("clone_channel_id_1")
        except Exception:
            pass
        await self.clone_links.create_index([("clone_channel_id", ASCENDING)], unique=True, sparse=True)
        await self.chat_rates.create_index([("chat_id", ASCENDING)], unique=True)
        await self.sent_log.create_index(
            [("job_id", ASCENDING), ("dest_id", ASCENDING), ("source_msg_id", ASCENDING)],
            unique=True,
        )

        await self.job_workers.create_index(
            [("job_id", ASCENDING), ("bot_id", ASCENDING)],
            unique=True,
        )
        await self.logs.create_index([("job_id", ASCENDING), ("ts", ASCENDING)])
        await self.channel_queue.create_index([("status", ASCENDING), ("created_at", ASCENDING)])
        await self.channel_queue.create_index([("clone_job", ASCENDING)])
        await self.account_tasks.create_index(
            [("account_id", ASCENDING), ("type", ASCENDING)],
            unique=True,
        )
        await self.mirror_queue.create_index(
            [("account_id", ASCENDING), ("status", ASCENDING), ("created_at", ASCENDING)]
        )
        await self.mirror_queue.create_index([("job_id", ASCENDING), ("status", ASCENDING)])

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

    async def list_admins(self) -> list[dict[str, Any]]:
        """Return all registered admin documents."""
        return await self._retry(
            "list_admins",
            lambda: self.admins.find({}).sort("user_id", ASCENDING).to_list(length=None),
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
            {
                "$set": {f"clones.{int(account_id)}": int(clone_channel_id)},
                "$unset": {f"mirror_blocked.{int(account_id)}": ""},
            },
        )

    async def set_channel_mirror_blocked(
        self,
        dest_channel_id: int,
        account_id: int,
        reason: str | None,
    ) -> None:
        """Mark or clear channels.mirror_blocked.<account_id>."""
        if reason:
            op: dict[str, Any] = {"$set": {f"mirror_blocked.{int(account_id)}": reason}}
        else:
            op = {"$unset": {f"mirror_blocked.{int(account_id)}": ""}}
        await self._retry(
            "set_channel_mirror_blocked",
            lambda: self.channels.update_one({"channel_id": int(dest_channel_id)}, op),
        )

    async def mark_channel_approve_only(self, channel_id: int, enabled: bool = True) -> None:
        """Persist channels.approve_only and approve_only_at timestamp for a destination channel."""
        update: dict[str, Any] = (
            {"$set": {"approve_only": True, "approve_only_at": utcnow()}}
            if enabled
            else {"$set": {"approve_only": False, "approve_only_at": None}}
        )
        await self._retry(
            "mark_channel_approve_only",
            lambda: self.channels.update_one({"channel_id": int(channel_id)}, update),
        )

    async def delete_channel(self, channel_id: int) -> None:
        """Disconnect a destination channel from MongoDB and unlink any backup clones."""
        cid = int(channel_id)
        await self.channels.delete_one({"channel_id": cid})
        await self.bots.update_many({}, {"$pull": {"admin_in": cid}})
        await self.channel_queue.delete_many(
            {"dest_channel_id": cid, "status": {"$in": ["pending", "awaiting_choice", "failed"]}}
        )
        await self.clone_links.delete_many({"main_channel_id": cid, "state": "awaiting_choice"})
        await self.lane_chunks.delete_many(
            {"lane_group": "clone", "main_channel_id": cid, "status": "pending"}
        )
        await self.clone_links.update_many(
            {"main_channel_id": cid},
            {"$set": {"state": "unlinked", "updated_at": utcnow()}},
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
    # Backup / Userbot Accounts & Owner Session
    # ------------------------------------------------------------------
    async def upsert_account(
        self,
        user_id: int,
        name: str,
        session_enc: str,
        username: str | None = None,
        role: str = "backup",
        phone_masked: str | None = None,
        is_owner: bool = False,
    ) -> dict[str, Any]:
        """Store or update an encrypted Telegram user session account."""
        set_fields: dict[str, Any] = {
            "name": name,
            "session_enc": session_enc,
            "username": username or "",
            "role": role,
            "is_owner": bool(is_owner),
            "updated_at": utcnow(),
        }
        if phone_masked is not None:
            set_fields["phone_masked"] = phone_masked
        doc = await self._retry(
            "upsert_account",
            lambda: self.accounts.find_one_and_update(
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
            ),
        )
        return doc

    async def upsert_userbot_account(
        self,
        user_id: int,
        name: str,
        session_enc: str,
        username: str | None = None,
        phone_masked: str | None = None,
        *,
        is_owner: bool = False,
    ) -> dict[str, Any]:
        """Save or update a userbot session (role='userbot', with unique is_owner=True)."""
        uid = int(user_id)
        if is_owner:
            await self._retry(
                "clear_previous_owner_account",
                lambda: self.accounts.update_many(
                    {"user_id": {"$ne": uid}, "$or": [{"is_owner": True}, {"role": "main"}]},
                    {"$set": {"is_owner": False, "role": "userbot"}},
                ),
            )
        return await self.upsert_account(
            user_id=uid,
            name=name,
            session_enc=session_enc,
            username=username,
            role="userbot",
            phone_masked=phone_masked,
            is_owner=bool(is_owner),
        )

    async def upsert_main_account(
        self,
        user_id: int,
        name: str,
        session_enc: str,
        username: str | None = None,
        phone_masked: str | None = None,
    ) -> dict[str, Any]:
        """Save or replace the unique owner userbot account (role='userbot', is_owner=True)."""
        return await self.upsert_userbot_account(
            user_id=user_id,
            name=name,
            session_enc=session_enc,
            username=username,
            phone_masked=phone_masked,
            is_owner=True,
        )

    async def get_owner_account(self) -> dict[str, Any] | None:
        """Fetch the single owner userbot account (is_owner=True, or legacy role='main')."""
        return await self._retry(
            "get_owner_account",
            lambda: self.accounts.find_one({"$or": [{"is_owner": True}, {"role": "main"}]}),
        )

    async def get_main_account(self) -> dict[str, Any] | None:
        """Backward-compatible alias for get_owner_account()."""
        return await self.get_owner_account()

    async def list_userbot_accounts(self) -> list[dict[str, Any]]:
        """Return all logged-in userbot accounts (owner first, then regular userbots)."""
        docs = await self._retry(
            "list_userbot_accounts",
            lambda: self.accounts.find({"role": {"$in": ["userbot", "main"]}}).to_list(length=None),
        )
        docs.sort(
            key=lambda a: (
                0 if (a.get("is_owner") or a.get("role") == "main") else 1,
                int(a.get("user_id", 0)),
            )
        )
        return docs

    async def list_userbots_page(
        self,
        page: int,
        page_size: int = 8,
    ) -> tuple[list[dict[str, Any]], int, int, int]:
        """Return (userbots_on_page, clamped_page, total_pages, total_count)."""
        all_docs = await self.list_userbot_accounts()
        total = len(all_docs)
        total_pages = max(1, (total + page_size - 1) // page_size)
        clamped = max(0, min(page, total_pages - 1))
        start = clamped * page_size
        return all_docs[start : start + page_size], clamped, total_pages, total

    async def list_accounts(self) -> list[dict[str, Any]]:
        """Return backup user accounts (role='backup') sorted by user_id."""
        return await self._retry(
            "list_accounts",
            lambda: self.accounts.find({"$or": [{"role": "backup"}, {"role": {"$exists": False}}]})
            .sort("user_id", ASCENDING)
            .to_list(length=None),
        )

    async def list_all_accounts(self) -> list[dict[str, Any]]:
        """Return all stored user accounts (userbots and backup)."""
        return await self._retry(
            "list_all_accounts",
            lambda: self.accounts.find({}).sort("user_id", ASCENDING).to_list(length=None),
        )

    async def find_userbot_usage(self, account_id: int) -> list[str]:
        """Return human-readable reasons preventing logout of account_id (active jobs/tasks)."""
        aid = int(account_id)
        reasons: list[str] = []
        jobs = await self._retry(
            "find_userbot_usage_jobs",
            lambda: self.jobs.find(
                {
                    "status": {"$in": ["running", "queued"]},
                    "$or": [{"account_id": aid}, {"slot": f"userbot:{aid}"}],
                },
                {"job_id": 1, "status": 1},
            ).to_list(length=None),
        )
        for j in jobs:
            reasons.append(f"{j.get('status')} forward job {j.get('job_id')}")
        tasks = await self._retry(
            "find_userbot_usage_tasks",
            lambda: self.account_tasks.find({"account_id": aid, "state": "running"}).to_list(length=None),
        )
        for t in tasks:
            reasons.append(f"active account task ({t.get('type')})")
        return reasons

    async def delete_account_session(self, account_id: int) -> None:
        """Delete a logged-out userbot account record and its tasks."""
        aid = int(account_id)
        await self._retry("delete_userbot_tasks", lambda: self.account_tasks.delete_many({"account_id": aid}))
        await self._retry("delete_userbot_account", lambda: self.accounts.delete_one({"user_id": aid}))

    async def get_account(self, user_id: int) -> dict[str, Any] | None:
        """Fetch a user account by user_id."""
        return await self._retry("get_account", lambda: self.accounts.find_one({"user_id": int(user_id)}))

    async def set_account_paused(self, user_id: int, paused: bool) -> dict[str, Any] | None:
        """Set or clear paused state on a backup account."""
        return await self._retry(
            "set_account_paused",
            lambda: self.accounts.find_one_and_update(
                {"user_id": int(user_id)},
                {"$set": {"paused": bool(paused), "updated_at": utcnow()}},
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def set_account_create_restricted(self, user_id: int, restricted: bool) -> None:
        """Record whether Telegram restricted channel creation on this backup account."""
        await self._retry(
            "set_account_create_restricted",
            lambda: self.accounts.update_one(
                {"user_id": int(user_id)},
                {"$set": {"create_restricted": bool(restricted), "updated_at": utcnow()}},
            ),
        )

    async def set_account_last_activity(self, user_id: int) -> None:
        """Update last_activity_at timestamp on a backup account."""
        await self._retry(
            "set_account_last_activity",
            lambda: self.accounts.update_one(
                {"user_id": int(user_id)},
                {"$set": {"last_activity_at": utcnow()}},
            ),
        )

    async def delete_account_and_mappings(self, account_id: int) -> None:
        """Delete backup account session, task records, clone links, and clone mappings (not TG channels)."""
        aid = int(account_id)
        await self._retry("delete_account_tasks", lambda: self.account_tasks.delete_many({"account_id": aid}))
        await self._retry("delete_account_cq", lambda: self.channel_queue.delete_many({"account_id": aid}))
        await self._retry("delete_account_mq", lambda: self.mirror_queue.delete_many({"account_id": aid}))
        await self._retry(
            "delete_account_clone_chunks",
            lambda: self.lane_chunks.delete_many({"account_id": aid, "lane_group": "clone"}),
        )
        await self._retry("delete_account_clone_links", lambda: self.clone_links.delete_many({"account_id": aid}))
        await self._retry(
            "unset_channel_clones",
            lambda: self.channels.update_many(
                {},
                {"$unset": {f"clones.{aid}": "", f"mirror_blocked.{aid}": ""}},
            ),
        )
        await self._retry("delete_account", lambda: self.accounts.delete_one({"user_id": aid}))

    async def upsert_account_task(
        self,
        account_id: int,
        task_type: str,
        **fields: Any,
    ) -> dict[str, Any]:
        """Insert or update an account_tasks document keyed by (account_id, type)."""
        aid = int(account_id)
        now = utcnow()
        set_fields = {k: v for k, v in fields.items()}
        set_fields["updated_at"] = now
        defaults: dict[str, Any] = {
            "account_id": aid,
            "type": task_type,
            "state": "idle",
            "done": 0,
            "total": 0,
            "current_channel": "",
            "now_text": "Idle: all caught up",
            "error_id": None,
            "error_text": None,
            "resumable": True,
        }
        on_insert = {k: v for k, v in defaults.items() if k not in set_fields}
        return await self._retry(
            "upsert_account_task",
            lambda: self.account_tasks.find_one_and_update(
                {"account_id": aid, "type": task_type},
                {"$set": set_fields, **({"$setOnInsert": on_insert} if on_insert else {})},
                upsert=True,
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def get_account_task(self, account_id: int, task_type: str) -> dict[str, Any] | None:
        """Fetch an account_tasks row for (account_id, task_type)."""
        return await self._retry(
            "get_account_task",
            lambda: self.account_tasks.find_one({"account_id": int(account_id), "type": task_type}),
        )

    async def list_account_tasks(self, account_id: int | None = None) -> list[dict[str, Any]]:
        """List account_tasks rows, optionally filtered by account_id."""
        query: dict[str, Any] = {"account_id": int(account_id)} if account_id is not None else {}
        return await self._retry(
            "list_account_tasks",
            lambda: self.account_tasks.find(query).to_list(length=None),
        )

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

    @staticmethod
    def derive_job_slot(sender: str, account_id: int | None = None) -> str:
        """Return canonical running slot id ('bots' or 'userbot:<account_id>')."""
        if str(sender or "bots") == "userbot":
            if account_id is not None:
                return f"userbot:{int(account_id)}"
            return "userbot"
        return "bots"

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
        sender: str = "bots",
        account_id: int | None = None,
        account_name: str = "",
        slot: str | None = None,
        eta_seconds: float | None = None,
    ) -> dict[str, Any]:
        """Create a job document and insert all message chunks into MongoDB."""
        low, high = min(first_id, last_id), max(first_id, last_id)
        job_id = new_job_id()
        now = utcnow()
        queue_order = await self._next_job_order()
        resolved_slot = slot or self.derive_job_slot(sender, account_id)
        position = (
            await self.jobs.count_documents({"status": "queued", "slot": resolved_slot}) + 1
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
            "sender": sender,
            "account_id": int(account_id) if account_id is not None else None,
            "account_name": account_name or "",
            "slot": resolved_slot,
            "eta_seconds": eta_seconds,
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

        # Create per-destination MAIN lane chunks for adaptive worker distribution
        if str(sender or "bots") == "bots" and not is_restricted and destinations:
            ch_docs = await self.get_channels_by_ids(destinations)
            ch_type_map = {int(c["channel_id"]): str(c.get("type") or "channel") for c in ch_docs}
            lane_docs: list[dict[str, Any]] = []
            for dest_id in destinations:
                d_int = int(dest_id)
                for c in chunk_docs:
                    lane_docs.append(
                        {
                            "job_id": job_id,
                            "lane_id": d_int,
                            "lane_group": "main",
                            "chat_type": ch_type_map.get(d_int, "channel"),
                            "account_id": None,
                            "main_channel_id": None,
                            "mode": mode,
                            "source": int(source),
                            "source_title": source_title,
                            "caption": caption,
                            "auto_pin": bool(auto_pin),
                            "chunk_index": int(c["chunk_index"]),
                            "from_id": int(c["from_id"]),
                            "to_id": int(c["to_id"]),
                            "msg_ids": list(c["msg_ids"]),
                            "status": "pending",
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
            if lane_docs:
                await self.lane_chunks.insert_many(lane_docs)
        return job_doc

    async def get_running_job(self, slot: str | None = None) -> dict[str, Any] | None:
        """Return the currently running forward job (optionally scoped to slot), or None."""
        query: dict[str, Any] = {"status": "running"}
        if slot is not None:
            query["slot"] = slot
        return await self._retry("get_running_job", lambda: self.jobs.find_one(query))

    async def get_running_job_for_slot(self, slot: str) -> dict[str, Any] | None:
        """Return the currently running job for a specific slot, or None."""
        return await self._retry(
            "get_running_job_for_slot",
            lambda: self.jobs.find_one({"status": "running", "slot": slot}),
        )

    async def find_running_dest_overlap(
        self,
        destinations: list[int],
        *,
        exclude_job_id: str | None = None,
    ) -> list[int]:
        """Return destination channel IDs targeted by both destinations and any running job."""
        dest_set = {int(d) for d in destinations}
        if not dest_set:
            return []
        running = await self.list_running_jobs()
        overlap: set[int] = set()
        for r in running:
            if exclude_job_id and r.get("job_id") == exclude_job_id:
                continue
            for d in r.get("destinations") or []:
                d_int = int(d)
                if d_int in dest_set:
                    overlap.add(d_int)
        return sorted(overlap)

    async def count_queued_jobs(self, slot: str | None = None) -> int:
        """Count jobs currently waiting in queued state (optionally for one slot)."""
        query: dict[str, Any] = {"status": "queued"}
        if slot is not None:
            query["slot"] = slot
        return await self._retry("count_queued_jobs", lambda: self.jobs.count_documents(query))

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

    async def claim_next_queued_job(self, slot: str | None = None) -> dict[str, Any] | None:
        """Atomically promote the oldest queued job to running for slot (or any free slot)."""
        now = utcnow()
        if slot is not None:
            if await self.get_running_job_for_slot(slot) is not None:
                return None
            doc = await self._retry(
                "claim_next_queued_job_slot",
                lambda: self.jobs.find_one_and_update(
                    {"status": "queued", "slot": slot},
                    {"$set": {"status": "running", "started_at": now, "position": 0, "pause_reason": None}},
                    sort=[("queue_order", ASCENDING), ("created_at", ASCENDING)],
                    return_document=ReturnDocument.AFTER,
                ),
            )
            if doc is not None:
                await self.recompute_queue_positions(slot)
            return doc

        running_jobs = await self.list_running_jobs()
        busy_slots = {
            r.get("slot") or self.derive_job_slot(r.get("sender", "bots"), r.get("account_id"))
            for r in running_jobs
        }
        queued_docs = await self._retry(
            "find_queued_jobs_for_free_slots",
            lambda: self.jobs.find({"status": "queued"})
            .sort([("queue_order", ASCENDING), ("created_at", ASCENDING)])
            .to_list(length=None),
        )
        for cand in queued_docs:
            cand_slot = cand.get("slot") or self.derive_job_slot(cand.get("sender", "bots"), cand.get("account_id"))
            if cand_slot in busy_slots:
                continue
            doc = await self._retry(
                "claim_next_queued_job",
                lambda jid=cand["job_id"]: self.jobs.find_one_and_update(
                    {"job_id": jid, "status": "queued"},
                    {"$set": {"status": "running", "started_at": now, "position": 0, "pause_reason": None}},
                    return_document=ReturnDocument.AFTER,
                ),
            )
            if doc is not None:
                await self.recompute_queue_positions(cand_slot)
                return doc
        return None

    async def claim_all_ready_queued_jobs(self) -> list[dict[str, Any]]:
        """Promote one queued job per currently idle slot and return the claimed jobs."""
        claimed: list[dict[str, Any]] = []
        while True:
            job = await self.claim_next_queued_job(slot=None)
            if job is None:
                break
            claimed.append(job)
        return claimed

    async def recompute_queue_positions(self, slot: str | None = None) -> None:
        """Update 1-based per-slot position field on remaining queued jobs."""
        query: dict[str, Any] = {"status": "queued"}
        if slot is not None:
            query["slot"] = slot
        queued = await self._retry(
            "recompute_queue_positions_find",
            lambda: self.jobs.find(query)
            .sort([("queue_order", ASCENDING), ("created_at", ASCENDING)])
            .to_list(length=None),
        )
        per_slot_pos: dict[str, int] = {}
        for doc in queued:
            s_key = doc.get("slot") or self.derive_job_slot(doc.get("sender", "bots"), doc.get("account_id"))
            pos = per_slot_pos.get(s_key, 0) + 1
            per_slot_pos[s_key] = pos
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
        await self._retry("clear_queued_lane_chunks", lambda: self.lane_chunks.delete_many({"job_id": {"$in": q_ids}}))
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
        await self._retry(
            "cancel_pending_lane_chunks",
            lambda: self.lane_chunks.update_many(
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

    async def set_job_auto_pin(self, job_id: str, auto_pin: bool) -> None:
        """Update auto_pin setting on a job at actual execution start."""
        await self._retry(
            "set_job_auto_pin",
            lambda: self.jobs.update_one({"job_id": job_id}, {"$set": {"auto_pin": bool(auto_pin)}}),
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
        lease_seconds: int = 300,
    ) -> dict[str, Any] | None:
        """Atomically claim the next pending chunk (find_one_and_update on status=pending)."""
        now = utcnow()
        doc = await self._retry(
            "claim_next_pending_chunk",
            lambda: self.chunks.find_one_and_update(
                {"job_id": job_id, "status": "pending"},
                {
                    "$set": {
                        "status": "claimed",
                        "worker_id": int(worker_id),
                        "lease_until": now + timedelta(seconds=lease_seconds),
                        "updated_at": now,
                    },
                    "$inc": {"attempts": 1},
                },
                sort=[("from_id", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            ),
        )
        if doc is not None:
            log.info(
                "[chunk_claimed] job=%s worker=%s range=%s-%s lease=%ss attempt=%s",
                job_id,
                int(worker_id),
                doc.get("from_id"),
                doc.get("to_id"),
                lease_seconds,
                doc.get("attempts"),
            )
        return doc

    async def renew_chunk_lease(
        self,
        chunk_id: Any,
        worker_id: int,
        lease_seconds: int = 300,
    ) -> bool:
        """Extend lease_until with fenced ownership check; return False if lease lost."""
        res = await self._retry(
            "renew_chunk_lease",
            lambda: self.chunks.update_one(
                {
                    "_id": chunk_id,
                    "worker_id": int(worker_id),
                    "status": {"$in": ["claimed", "in_progress"]},
                },
                {
                    "$set": {
                        "lease_until": utcnow() + timedelta(seconds=lease_seconds),
                        "updated_at": utcnow(),
                    }
                },
            ),
        )
        return bool(res.matched_count > 0)

    async def refresh_chunk_lease(
        self,
        chunk_id: Any,
        lease_seconds: int = 300,
        *,
        worker_id: int | None = None,
    ) -> bool:
        """Extend lease_until while a worker sleeps during FloodWait or uploads."""
        if worker_id is not None:
            return await self.renew_chunk_lease(chunk_id, int(worker_id), lease_seconds)
        res = await self._retry(
            "refresh_chunk_lease",
            lambda: self.chunks.update_one(
                {"_id": chunk_id, "status": {"$in": ["claimed", "in_progress"]}},
                {"$set": {"lease_until": utcnow() + timedelta(seconds=lease_seconds), "updated_at": utcnow()}},
            ),
        )
        return bool(res.matched_count > 0)

    async def complete_chunk(
        self,
        chunk_id: Any,
        sent: list[dict[str, Any]],
        error: str | None = None,
        failed_msg_ids: list[int] | None = None,
        mark_failed: bool = False,
        pin_ok: int = 0,
        pin_failed: int = 0,
        pin_error: str | None = None,
        *,
        worker_id: int | None = None,
    ) -> bool:
        """Mark a chunk as done (or failed), fenced by worker_id & claimed status when provided."""
        status = "failed" if mark_failed else "done"
        filt: dict[str, Any] = {"_id": chunk_id}
        if worker_id is not None:
            filt["worker_id"] = int(worker_id)
            filt["status"] = {"$in": ["claimed", "in_progress"]}
        res_doc = await self._retry(
            "complete_chunk",
            lambda: self.chunks.find_one_and_update(
                filt,
                {
                    "$set": {
                        "status": status,
                        "lease_until": None,
                        "sent": sent,
                        "error": error,
                        "failed_msg_ids": list(failed_msg_ids or []),
                        "pin_ok": int(pin_ok),
                        "pin_failed": int(pin_failed),
                        "pin_error": pin_error,
                        "updated_at": utcnow(),
                    }
                },
                return_document=ReturnDocument.AFTER,
            ),
        )
        if res_doc is None:
            return False

        # Keep synthesized MAIN lane_chunks synchronized when direct chunk helpers/tests update chunks
        jid = res_doc.get("job_id")
        cidx = res_doc.get("chunk_index")
        if jid is not None and cidx is not None:
            sent_by_dest = {int(s["dest_id"]): [int(m) for m in (s.get("msg_ids") or [])] for s in (sent or [])}
            common_upd = {
                "status": status,
                "lease_until": None,
                "error": error,
                "failed_msg_ids": list(failed_msg_ids or []),
                "pin_ok": int(pin_ok),
                "pin_failed": int(pin_failed),
                "pin_error": pin_error,
                "updated_at": utcnow(),
            }
            if sent_by_dest:
                for d_id, m_ids in sent_by_dest.items():
                    await self._retry(
                        "sync_lane_chunk_from_complete_chunk",
                        lambda did=d_id, mids=m_ids: self.lane_chunks.update_many(
                            {"job_id": jid, "chunk_index": int(cidx), "lane_group": "main", "lane_id": did},
                            {"$set": {**common_upd, "sent_msg_ids": mids}},
                        ),
                    )
                await self._retry(
                    "sync_other_lane_chunks_from_complete_chunk",
                    lambda: self.lane_chunks.update_many(
                        {
                            "job_id": jid,
                            "chunk_index": int(cidx),
                            "lane_group": "main",
                            "lane_id": {"$nin": list(sent_by_dest.keys())},
                        },
                        {"$set": common_upd},
                    ),
                )
            else:
                await self._retry(
                    "sync_all_lane_chunks_from_complete_chunk",
                    lambda: self.lane_chunks.update_many(
                        {"job_id": jid, "chunk_index": int(cidx), "lane_group": "main"},
                        {"$set": common_upd},
                    ),
                )
        return True

    async def release_chunk_to_pending(
        self,
        chunk_id: Any,
        error: str | None = None,
        *,
        worker_id: int | None = None,
        job_id: str | None = None,
        chunk_range: str | None = None,
        reason: str = "released",
    ) -> bool:
        """Return a claimed/in_progress chunk back to pending (fenced when worker_id is provided)."""
        filt: dict[str, Any] = {"_id": chunk_id}
        if worker_id is not None:
            filt["worker_id"] = int(worker_id)
            filt["status"] = {"$in": ["claimed", "in_progress"]}
        update: dict[str, Any] = {
            "status": "pending",
            "worker_id": None,
            "lease_until": None,
            "updated_at": utcnow(),
        }
        if error is not None:
            update["error"] = error
        res = await self._retry(
            "release_chunk_to_pending",
            lambda: self.chunks.update_one(filt, {"$set": update}),
        )
        if res.matched_count > 0:
            log.info(
                "[chunk_released] job=%s worker=%s range=%s reason=%s",
                job_id or "-",
                worker_id if worker_id is not None else "-",
                chunk_range or str(chunk_id),
                reason,
            )
        return bool(res.matched_count > 0)

    async def reclaim_expired_leases(self, job_id: str) -> list[dict[str, Any]]:
        """Reclaim any claimed/in_progress chunks whose lease_until has expired and log each."""
        now = utcnow()
        expired = await self._retry(
            "find_expired_leases",
            lambda: self.chunks.find(
                {
                    "job_id": job_id,
                    "status": {"$in": ["claimed", "in_progress"]},
                    "lease_until": {"$lt": now},
                }
            ).to_list(length=None),
        )
        reclaimed: list[dict[str, Any]] = []
        for ch in expired:
            prev_worker = ch.get("worker_id")
            updated = await self._retry(
                "reclaim_one_expired_lease",
                lambda cid=ch["_id"]: self.chunks.find_one_and_update(
                    {
                        "_id": cid,
                        "status": {"$in": ["claimed", "in_progress"]},
                        "lease_until": {"$lt": utcnow()},
                    },
                    {
                        "$set": {
                            "status": "pending",
                            "worker_id": None,
                            "lease_until": None,
                            "updated_at": utcnow(),
                        }
                    },
                    return_document=ReturnDocument.AFTER,
                ),
            )
            if updated is not None:
                log.warning(
                    "[chunk_lease_expired] job=%s worker=%s range=%s-%s",
                    job_id,
                    prev_worker,
                    ch.get("from_id"),
                    ch.get("to_id"),
                )
                reclaimed.append(
                    {
                        "chunk_id": ch["_id"],
                        "from_id": ch.get("from_id"),
                        "to_id": ch.get("to_id"),
                        "worker_id": prev_worker,
                    }
                )
        return reclaimed

    async def release_expired_leases(self, job_id: str) -> int:
        """Reclaim any claimed/in_progress chunks whose lease_until has expired."""
        reclaimed = await self.reclaim_expired_leases(job_id)
        return len(reclaimed)

    async def reset_inflight_chunks_for_recovery(self, job_id: str) -> int:
        """Reset all claimed/in_progress chunks (and lane_chunks) of an interrupted job back to pending."""
        now = utcnow()
        res1 = await self._retry(
            "reset_inflight_chunks_for_recovery",
            lambda: self.chunks.update_many(
                {"job_id": job_id, "status": {"$in": ["claimed", "in_progress"]}},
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
        res2 = await self._retry(
            "reset_inflight_lane_chunks_for_recovery",
            lambda: self.lane_chunks.update_many(
                {"job_id": job_id, "status": {"$in": ["claimed", "in_progress"]}},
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
        return int(res1.modified_count) + int(res2.modified_count)

    async def reserve_sent_log(
        self,
        job_id: str,
        dest_id: int,
        source_msg_id: int,
        *,
        worker_id: int | None = None,
    ) -> bool:
        """Atomically reserve (job_id, dest_id, source_msg_id) in sent_log; False on duplicate."""
        doc = {
            "job_id": job_id,
            "dest_id": int(dest_id),
            "source_msg_id": int(source_msg_id),
            "worker_id": worker_id,
            "ts": utcnow(),
        }
        try:
            await self._retry("reserve_sent_log", lambda: self.sent_log.insert_one(doc))
            return True
        except DuplicateKeyError:
            return False

    async def release_sent_log(self, job_id: str, dest_id: int, source_msg_id: int) -> None:
        """Remove an unused sent_log reservation if the Telegram send itself failed before succeeding."""
        await self._retry(
            "release_sent_log",
            lambda: self.sent_log.delete_one(
                {"job_id": job_id, "dest_id": int(dest_id), "source_msg_id": int(source_msg_id)}
            ),
        )

    async def set_turn_ptr(self, job_id: str, turn_ptr: int) -> None:
        """Persist the ordered-mode clockwise turn pointer on the job."""
        await self._retry(
            "set_turn_ptr",
            lambda: self.jobs.update_one({"job_id": job_id}, {"$set": {"turn_ptr": int(turn_ptr)}}),
        )

    async def get_job_chunk_counts(self, job_id: str) -> dict[str, int]:
        """Return counts of pending, claimed/in_progress, done, failed, and cancelled chunks."""
        lane_docs = await self._retry(
            "get_job_lane_chunk_counts",
            lambda: self.lane_chunks.find(
                {"job_id": job_id, "lane_group": "main"},
                {"status": 1, "failed_msg_ids": 1},
            ).to_list(length=None),
        )
        docs = lane_docs if lane_docs else await self._retry(
            "get_job_chunk_counts",
            lambda: self.chunks.find(
                {"job_id": job_id},
                {"status": 1, "failed_msg_ids": 1},
            ).to_list(length=None),
        )
        counts = {
            "pending": 0,
            "claimed": 0,
            "in_progress": 0,
            "done": 0,
            "failed": 0,
            "cancelled": 0,
            "partial_failures": 0,
        }
        for d in docs:
            st = d.get("status", "pending")
            if st in ("claimed", "in_progress"):
                counts["claimed"] += 1
                counts["in_progress"] += 1
            else:
                counts[st] = counts.get(st, 0) + 1
            if d.get("failed_msg_ids"):
                counts["partial_failures"] += 1
        return counts

    async def get_job_chunks(self, job_id: str) -> list[dict[str, Any]]:
        """Return chunk views for a job (synthesizing from lane_chunks when lane_chunks exist)."""
        lane_docs = await self._retry(
            "get_job_lane_chunks",
            lambda: self.lane_chunks.find({"job_id": job_id, "lane_group": "main"})
            .sort([("chunk_index", ASCENDING), ("lane_id", ASCENDING)])
            .to_list(length=None),
        )
        if not lane_docs:
            return await self._retry(
                "get_job_chunks",
                lambda: self.chunks.find({"job_id": job_id}).sort("chunk_index", ASCENDING).to_list(length=None),
            )
        # Aggregate lane_chunks per chunk_index into canonical chunk format for UI/Delete compatibility
        base_chunks = await self._retry(
            "get_job_base_chunks",
            lambda: self.chunks.find({"job_id": job_id}).sort("chunk_index", ASCENDING).to_list(length=None),
        )
        by_idx: dict[int, list[dict[str, Any]]] = {}
        for lc in lane_docs:
            by_idx.setdefault(int(lc.get("chunk_index", 0)), []).append(lc)

        out: list[dict[str, Any]] = []
        for bc in base_chunks:
            cidx = int(bc.get("chunk_index", 0))
            lcs = by_idx.get(cidx) or []
            if not lcs:
                out.append(bc)
                continue
            clones_by_dest = {
                int(s["dest_id"]): list(s.get("clones") or [])
                for s in (bc.get("sent") or [])
                if "dest_id" in s
            }
            sent_list = [
                {
                    "dest_id": int(l["lane_id"]),
                    "msg_ids": [int(m) for m in (l.get("sent_msg_ids") or [])],
                    "clones": clones_by_dest.get(int(l["lane_id"]), []),
                }
                for l in lcs
                if l.get("sent_msg_ids")
            ]
            statuses = [l.get("status", "pending") for l in lcs]
            if all(s == "done" for s in statuses):
                agg_status = "done"
            elif any(s == "claimed" for s in statuses):
                agg_status = "claimed"
            elif any(s == "pending" for s in statuses):
                agg_status = "pending"
            elif any(s == "failed" for s in statuses) and not sent_list:
                agg_status = "failed"
            elif all(s == "cancelled" for s in statuses):
                agg_status = "cancelled"
            else:
                agg_status = "done" if sent_list else statuses[0]

            failed_ids = sorted({int(m) for l in lcs for m in (l.get("failed_msg_ids") or [])})
            pin_ok = sum(int(l.get("pin_ok") or 0) for l in lcs)
            pin_failed = sum(int(l.get("pin_failed") or 0) for l in lcs)
            pin_err = next((l.get("pin_error") for l in lcs if l.get("pin_error")), None)
            err = next((l.get("error") for l in lcs if l.get("error")), None)
            out.append(
                {
                    "_id": bc["_id"],
                    "job_id": job_id,
                    "chunk_index": cidx,
                    "from_id": bc.get("from_id"),
                    "to_id": bc.get("to_id"),
                    "msg_ids": list(bc.get("msg_ids") or []),
                    "status": agg_status,
                    "worker_id": lcs[0].get("worker_id"),
                    "sent": sent_list,
                    "failed_msg_ids": failed_ids,
                    "pin_ok": pin_ok,
                    "pin_failed": pin_failed,
                    "pin_error": pin_err,
                    "error": err,
                }
            )
        return out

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
        """Reset failed or partially-failed chunks and lane_chunks to pending for retry."""
        now = utcnow()
        lane_docs = await self.lane_chunks.find(
            {
                "job_id": job_id,
                "$or": [{"status": "failed"}, {"failed_msg_ids.0": {"$exists": True}}],
            }
        ).to_list(length=None)
        lane_indices: set[int] = set()
        for lc in lane_docs:
            retry_ids = lc.get("failed_msg_ids") or lc.get("msg_ids") or []
            if not retry_ids:
                continue
            await self.lane_chunks.update_one(
                {"_id": lc["_id"]},
                {
                    "$set": {
                        "msg_ids": list(retry_ids),
                        "from_id": int(min(retry_ids)),
                        "to_id": int(max(retry_ids)),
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
            lane_indices.add(int(lc.get("chunk_index", 0)))

        chunks = await self.chunks.find(
            {
                "job_id": job_id,
                "$or": [
                    {"status": "failed"},
                    {"failed_msg_ids.0": {"$exists": True}},
                ],
            }
        ).to_list(length=None)
        chunk_requeued = 0
        for ch in chunks:
            retry_ids = ch.get("failed_msg_ids") or ch.get("msg_ids") or []
            if not retry_ids:
                continue
            await self.chunks.update_one(
                {"_id": ch["_id"]},
                {
                    "$set": {
                        "msg_ids": list(retry_ids),
                        "from_id": int(min(retry_ids)),
                        "to_id": int(max(retry_ids)),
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
            chunk_requeued += 1

        requeued = len(lane_indices) if lane_indices else chunk_requeued
        if requeued > 0:
            await self.jobs.update_one(
                {"job_id": job_id},
                {"$set": {"status": "running", "finished_at": None}},
            )
        return requeued

    async def delete_job_details(self, job_id: str) -> None:
        """Delete job-scoped records ONLY: chunks, lane_chunks, logs, sent_log, job_workers, jobs."""
        await self.chunks.delete_many({"job_id": job_id})
        await self.lane_chunks.delete_many({"job_id": job_id})
        await self.logs.delete_many({"job_id": job_id})
        await self.sent_log.delete_many({"job_id": job_id})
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
        """Enqueue clone channel creation requests if not already pending/creating/awaiting_choice/done."""
        inserted = 0
        now = utcnow()
        for item in items:
            account_id = int(item["account_id"])
            dest_channel_id = int(item["dest_channel_id"])
            existing = await self.channel_queue.find_one(
                {
                    "account_id": account_id,
                    "dest_channel_id": dest_channel_id,
                    "status": {"$in": ["pending", "creating", "awaiting_choice", "done"]},
                },
                {"_id": 1},
            )
            if existing is not None:
                continue
            await self.channel_queue.insert_one(
                {
                    "clone_job": str(item.get("clone_job") or uuid4().hex[:10]),
                    "channel_title": item["channel_title"],
                    "channel_type": str(item.get("channel_type") or "channel"),
                    "account_id": account_id,
                    "dest_channel_id": dest_channel_id,
                    "status": "pending",
                    "decision": None,
                    "candidates": [],
                    "pending_candidate_id": None,
                    "pending_msg_count": 0,
                    "note": None,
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

    async def claim_next_channel_queue_item(self, account_id: int | None = None) -> dict[str, Any] | None:
        """Claim the next ready pending item from channel_queue (skipping paused accounts)."""
        query: dict[str, Any] = {
            "status": "pending",
            "$or": [
                {"next_retry_at": None},
                {"next_retry_at": {"$lte": utcnow()}},
            ],
        }
        if account_id is not None:
            query["account_id"] = int(account_id)
        else:
            paused_accs = await self._retry(
                "find_paused_accounts_cq",
                lambda: self.accounts.find({"paused": True}, {"user_id": 1}).to_list(length=None),
            )
            paused_ids = [int(a["user_id"]) for a in paused_accs]
            if paused_ids:
                query["account_id"] = {"$nin": paused_ids}
        return await self._retry(
            "claim_next_channel_queue_item",
            lambda: self.channel_queue.find_one_and_update(
                query,
                {
                    "$set": {"status": "creating", "updated_at": utcnow()},
                    "$inc": {"attempts": 1},
                },
                sort=[("created_at", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def release_channel_queue_item_to_pending(self, item_id: Any, error: str | None = None) -> None:
        """Return an interrupted channel_queue item to pending for Resume from checkpoint."""
        await self._retry(
            "release_channel_queue_item_to_pending",
            lambda: self.channel_queue.update_one(
                {"_id": item_id},
                {
                    "$set": {"status": "pending", "next_retry_at": None, "error": error, "updated_at": utcnow()},
                    "$inc": {"attempts": -1},
                },
            ),
        )

    async def count_account_channel_queue(self, account_id: int) -> tuple[int, int]:
        """Return (done_count, total_count) for account_id's channel creations."""
        aid = int(account_id)
        total = await self._retry(
            "count_acc_cq_total",
            lambda: self.channel_queue.count_documents({"account_id": aid}),
        )
        done = await self._retry(
            "count_acc_cq_done",
            lambda: self.channel_queue.count_documents({"account_id": aid, "status": "done"}),
        )
        return int(done), int(total)

    async def prepare_account_channel_queue_for_resume(self, account_id: int) -> int:
        """Clear backoff timestamps and creating status for account_id on Resume."""
        res = await self._retry(
            "prepare_account_cq_resume",
            lambda: self.channel_queue.update_many(
                {"account_id": int(account_id), "status": {"$in": ["pending", "creating"]}},
                {"$set": {"status": "pending", "next_retry_at": None, "updated_at": utcnow()}},
            ),
        )
        return int(res.modified_count)

    # ------------------------------------------------------------------
    # Mirror Queue (Workers copy dest -> clone)
    # ------------------------------------------------------------------
    async def enqueue_mirror_items(self, items: list[dict[str, Any]]) -> int:
        """Insert pending worker-mirror items in bulk preserving order."""
        if not items:
            return 0
        now = utcnow()
        docs = []
        for seq, it in enumerate(items):
            docs.append(
                {
                    "job_id": it["job_id"],
                    "chunk_id": it["chunk_id"],
                    "chunk_index": int(it.get("chunk_index", 0)),
                    "seq": seq,
                    "account_id": int(it["account_id"]),
                    "account_name": str(it.get("account_name") or it["account_id"]),
                    "dest_id": int(it["dest_id"]),
                    "dest_title": str(it.get("dest_title") or it["dest_id"]),
                    "clone_id": int(it["clone_id"]),
                    "clone_title": str(it.get("clone_title") or it.get("dest_title") or it["clone_id"]),
                    "msg_ids": [int(m) for m in (it.get("msg_ids") or [])],
                    "text_flags": [bool(f) for f in (it.get("text_flags") or [])],
                    "auto_pin": bool(it.get("auto_pin", False)),
                    "mode": str(it.get("mode") or "fast"),
                    "sender": str(it.get("sender") or "bots"),
                    "status": "pending",
                    "error": None,
                    "created_at": now,
                    "updated_at": now,
                }
            )
        await self._retry("enqueue_mirror_items", lambda: self.mirror_queue.insert_many(docs))
        return len(docs)

    async def reset_stuck_mirror_items(self) -> int:
        """Reset any in_progress mirror_queue items back to pending after restart."""
        res = await self._retry(
            "reset_stuck_mirror_items",
            lambda: self.mirror_queue.update_many(
                {"status": "in_progress"},
                {"$set": {"status": "pending", "updated_at": utcnow()}},
            ),
        )
        return int(res.modified_count)

    async def claim_next_mirror_batch(
        self,
        *,
        account_id: int | None = None,
        job_id: str | None = None,
        max_messages: int = 10,
    ) -> list[dict[str, Any]]:
        """Atomically claim a ordered batch (up to max_messages) for one clone channel."""
        paused_accs = await self._retry(
            "find_paused_accounts_mq",
            lambda: self.accounts.find({"paused": True}, {"user_id": 1}).to_list(length=None),
        )
        paused_ids = {int(a["user_id"]) for a in paused_accs}
        if account_id is not None and int(account_id) in paused_ids:
            return []

        base_q: dict[str, Any] = {"status": "pending"}
        if account_id is not None:
            base_q["account_id"] = int(account_id)
        elif paused_ids:
            base_q["account_id"] = {"$nin": sorted(paused_ids)}
        if job_id is not None:
            base_q["job_id"] = job_id

        first = await self._retry(
            "claim_first_mirror_item",
            lambda: self.mirror_queue.find_one_and_update(
                base_q,
                {"$set": {"status": "in_progress", "updated_at": utcnow()}},
                sort=[("created_at", ASCENDING), ("chunk_index", ASCENDING), ("seq", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            ),
        )
        if first is None:
            return []

        claimed = [first]
        total_msgs = len(first.get("msg_ids") or [])
        if total_msgs >= max_messages:
            return claimed

        # Coalesce consecutive pending items for the exact same (job_id, account_id, dest_id, clone_id)
        while total_msgs < max_messages:
            nxt = await self._retry(
                "peek_next_mirror_item",
                lambda: self.mirror_queue.find_one(
                    {
                        "job_id": first["job_id"],
                        "account_id": int(first["account_id"]),
                        "dest_id": int(first["dest_id"]),
                        "clone_id": int(first["clone_id"]),
                        "status": "pending",
                    },
                    sort=[("chunk_index", ASCENDING), ("seq", ASCENDING), ("created_at", ASCENDING)],
                ),
            )
            if nxt is None:
                break
            nxt_len = len(nxt.get("msg_ids") or [])
            if total_msgs + nxt_len > max_messages:
                break
            got = await self._retry(
                "claim_next_mirror_item",
                lambda nid=nxt["_id"]: self.mirror_queue.find_one_and_update(
                    {"_id": nid, "status": "pending"},
                    {"$set": {"status": "in_progress", "updated_at": utcnow()}},
                    return_document=ReturnDocument.AFTER,
                ),
            )
            if got is None:
                break
            claimed.append(got)
            total_msgs += nxt_len
        return claimed

    async def has_active_job_mirrors(self, job_id: str) -> bool:
        """Return True if unpaused accounts still have pending/in_progress mirror items for job_id."""
        paused_accs = await self._retry(
            "find_paused_for_job_mirrors",
            lambda: self.accounts.find({"paused": True}, {"user_id": 1}).to_list(length=None),
        )
        paused_ids = [int(a["user_id"]) for a in paused_accs]
        query: dict[str, Any] = {"job_id": job_id, "status": {"$in": ["pending", "in_progress"]}}
        if paused_ids:
            query["account_id"] = {"$nin": paused_ids}
        doc = await self._retry("has_active_job_mirrors", lambda: self.mirror_queue.find_one(query, {"_id": 1}))
        return doc is not None

    async def complete_mirror_items(
        self,
        item_ids: list[Any],
        clone_msg_ids_per_item: list[list[int]],
        *,
        pin_ok: int = 0,
        pin_failed: int = 0,
        pin_error: str | None = None,
    ) -> None:
        """Mark mirror_queue items done and persist resulting clone message IDs on chunks."""
        now = utcnow()
        for item_id, cids in zip(item_ids, clone_msg_ids_per_item):
            item = await self._retry(
                "complete_mirror_item",
                lambda iid=item_id: self.mirror_queue.find_one_and_update(
                    {"_id": iid},
                    {"$set": {"status": "done", "error": None, "updated_at": now}},
                    return_document=ReturnDocument.AFTER,
                ),
            )
            if item is not None and cids:
                await self.append_chunk_clone_sent(
                    chunk_id=item["chunk_id"],
                    dest_id=int(item["dest_id"]),
                    account_id=int(item["account_id"]),
                    clone_id=int(item["clone_id"]),
                    clone_msg_ids=cids,
                )
        if item_ids and (pin_ok > 0 or pin_failed > 0):
            first_item = await self._retry(
                "get_first_mirror_for_pins",
                lambda: self.mirror_queue.find_one({"_id": item_ids[0]}),
            )
            if first_item is not None:
                upd: dict[str, Any] = {"$inc": {"pin_ok": int(pin_ok), "pin_failed": int(pin_failed)}}
                if pin_error:
                    upd["$set"] = {"pin_error": pin_error}
                await self._retry(
                    "update_chunk_mirror_pins",
                    lambda cid=first_item["chunk_id"], u=upd: self.chunks.update_one({"_id": cid}, u),
                )

    async def append_chunk_clone_sent(
        self,
        *,
        chunk_id: Any,
        dest_id: int,
        account_id: int,
        clone_id: int,
        clone_msg_ids: list[int],
    ) -> None:
        """Append clone msg_ids into chunk.sent entry for dest_id (needed for Delete)."""
        chunk = await self._retry("get_chunk_for_clone", lambda: self.chunks.find_one({"_id": chunk_id}))
        if chunk is None:
            return
        sent_list: list[dict[str, Any]] = list(chunk.get("sent") or [])
        updated = False
        for entry in sent_list:
            if int(entry.get("dest_id", 0)) == int(dest_id):
                clones = list(entry.get("clones") or [])
                clones.append(
                    {
                        "account_id": int(account_id),
                        "channel_id": int(clone_id),
                        "msg_ids": [int(m) for m in clone_msg_ids],
                    }
                )
                entry["clones"] = clones
                updated = True
                break
        if updated:
            await self._retry(
                "save_chunk_clone_sent",
                lambda: self.chunks.update_one({"_id": chunk_id}, {"$set": {"sent": sent_list}}),
            )

    async def release_mirror_items_pending(self, item_ids: list[Any], error: str | None = None) -> None:
        """Return in_progress mirror_queue items back to pending."""
        if not item_ids:
            return
        await self._retry(
            "release_mirror_items_pending",
            lambda: self.mirror_queue.update_many(
                {"_id": {"$in": item_ids}},
                {"$set": {"status": "pending", "error": error, "updated_at": utcnow()}},
            ),
        )

    async def mark_mirror_items_blocked(self, account_id: int, dest_id: int, reason: str) -> int:
        """Mark all pending/in_progress mirror items for (account_id, dest_id) mirror_blocked."""
        await self.set_channel_mirror_blocked(dest_id, account_id, reason)
        res = await self._retry(
            "mark_mirror_items_blocked",
            lambda: self.mirror_queue.update_many(
                {"account_id": int(account_id), "dest_id": int(dest_id), "status": {"$in": ["pending", "in_progress"]}},
                {"$set": {"status": "mirror_blocked", "error": reason, "updated_at": utcnow()}},
            ),
        )
        return int(res.modified_count)

    async def mark_mirror_items_error(self, item_ids: list[Any], error: str) -> None:
        """Mark mirror_queue items as error (e.g. worker lost admin rights in clone)."""
        if not item_ids:
            return
        await self._retry(
            "mark_mirror_items_error",
            lambda: self.mirror_queue.update_many(
                {"_id": {"$in": item_ids}},
                {"$set": {"status": "error", "error": error, "updated_at": utcnow()}},
            ),
        )

    async def count_account_mirror_progress(self, account_id: int) -> dict[str, Any]:
        """Compute message-level mirror progress & active/blocked info for an account."""
        aid = int(account_id)
        docs = await self._retry(
            "count_account_mirror_progress",
            lambda: self.mirror_queue.find({"account_id": aid}).to_list(length=None),
        )
        done_msgs = 0
        total_msgs = 0
        current_channel = ""
        has_active = False
        blocked_reason = None
        error_reason = None
        for d in docs:
            n = len(d.get("msg_ids") or [])
            st = d.get("status")
            total_msgs += n
            if st == "done":
                done_msgs += n
            elif st in ("pending", "in_progress"):
                has_active = True
                if not current_channel or st == "in_progress":
                    current_channel = str(d.get("clone_title") or d.get("clone_id") or "")
            elif st == "mirror_blocked" and not blocked_reason:
                blocked_reason = str(d.get("error") or "Destination has restrict saving content")
            elif st == "error" and not error_reason:
                error_reason = str(d.get("error") or "Mirror error")
        return {
            "done_msgs": done_msgs,
            "total_msgs": total_msgs,
            "current_channel": current_channel,
            "has_active": has_active,
            "blocked_reason": blocked_reason,
            "error_reason": error_reason,
        }

    async def mark_channel_queue_done(
        self,
        item_id: Any,
        created_channel_id: int,
        *,
        decision: str = "created",
        note: str | None = None,
    ) -> None:
        """Mark a clone channel queue item as done (either 'created' or 'connected')."""
        await self._retry(
            "mark_channel_queue_done",
            lambda: self.channel_queue.update_one(
                {"_id": item_id},
                {
                    "$set": {
                        "status": "done",
                        "decision": decision,
                        "created_channel_id": int(created_channel_id),
                        "candidates": [],
                        "pending_candidate_id": None,
                        "pending_msg_count": 0,
                        "note": note,
                        "error": None,
                        "updated_at": utcnow(),
                    }
                },
            ),
        )

    async def mark_channel_queue_awaiting_choice(
        self,
        item_id: Any,
        *,
        clone_job: str,
        account_id: int,
        dest_channel_id: int,
        main_title: str,
        candidates: list[dict[str, Any]] | None = None,
        pending_candidate_id: int | None = None,
        pending_msg_count: int = 0,
        note: str | None = None,
    ) -> None:
        """Put a clone job into awaiting_choice in both channel_queue and clone_links."""
        now = utcnow()
        await self._retry(
            "mark_cq_awaiting_choice",
            lambda: self.channel_queue.update_one(
                {"_id": item_id},
                {
                    "$set": {
                        "clone_job": clone_job,
                        "status": "awaiting_choice",
                        "candidates": list(candidates or []),
                        "pending_candidate_id": int(pending_candidate_id) if pending_candidate_id is not None else None,
                        "pending_msg_count": int(pending_msg_count),
                        "note": note,
                        "error": None,
                        "updated_at": now,
                    }
                },
            ),
        )
        await self.upsert_awaiting_clone_link(
            account_id=account_id,
            main_channel_id=dest_channel_id,
            main_title=main_title,
            clone_job=clone_job,
            candidates=candidates,
            pending_candidate_id=pending_candidate_id,
            pending_msg_count=pending_msg_count,
        )

    async def get_channel_queue_by_clone_job(self, clone_job: str) -> dict[str, Any] | None:
        """Fetch a channel_queue item by its short clone_job identifier."""
        return await self._retry(
            "get_cq_by_clone_job",
            lambda: self.channel_queue.find_one({"clone_job": str(clone_job)}),
        )

    async def count_account_channel_queue_breakdown(self, account_id: int) -> dict[str, Any]:
        """Return summary counters (total, connected, created, failed_or_waiting, notes) for an account."""
        aid = int(account_id)
        docs = await self._retry(
            "cq_breakdown",
            lambda: self.channel_queue.find({"account_id": aid}).to_list(length=None),
        )
        total = len(docs)
        connected = sum(1 for d in docs if d.get("status") == "done" and d.get("decision") == "connected")
        created = sum(1 for d in docs if d.get("status") == "done" and d.get("decision") != "connected")
        failed_or_waiting = sum(1 for d in docs if d.get("status") in ("failed", "awaiting_choice"))
        pending = sum(1 for d in docs if d.get("status") in ("pending", "creating"))
        notes: list[str] = []
        for d in docs:
            if d.get("note"):
                notes.append(str(d["note"]))
            elif d.get("status") == "failed" and d.get("error"):
                notes.append(f"{d.get('channel_title')}: {d['error']}")
            elif d.get("status") == "awaiting_choice":
                notes.append(f"{d.get('channel_title')}: waiting for admin choice")
        return {
            "total": total,
            "connected": connected,
            "created": created,
            "failed_or_waiting": failed_or_waiting,
            "pending": pending,
            "notes": notes,
        }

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

    # ------------------------------------------------------------------
    # Adaptive Chat Rates (chat_rates)
    # ------------------------------------------------------------------
    async def get_chat_rate(self, chat_id: int) -> float | None:
        """Return learned send rate (msg/s) for chat_id, or None."""
        doc = await self._retry(
            "get_chat_rate",
            lambda: self.chat_rates.find_one({"chat_id": int(chat_id)}),
        )
        if doc is None or doc.get("rate") is None:
            return None
        return float(doc["rate"])

    async def set_chat_rate(self, chat_id: int, rate: float) -> None:
        """Persist learned adaptive rate for chat_id in chat_rates."""
        await self._retry(
            "set_chat_rate",
            lambda: self.chat_rates.update_one(
                {"chat_id": int(chat_id)},
                {"$set": {"chat_id": int(chat_id), "rate": float(rate), "updated_at": utcnow()}},
                upsert=True,
            ),
        )

    # ------------------------------------------------------------------
    # Per-Lane Work Chunks (lane_chunks)
    # ------------------------------------------------------------------
    async def claim_next_pending_lane_chunk(
        self,
        lane_id: int,
        worker_id: int,
        *,
        job_id: str | None = None,
        lane_group: str | None = None,
        lease_seconds: int = 300,
    ) -> dict[str, Any] | None:
        """Atomically claim lowest-from_id pending lane chunk for (lane_id, worker_id)."""
        now = utcnow()
        query: dict[str, Any] = {"lane_id": int(lane_id), "status": "pending"}
        if job_id is not None:
            query["job_id"] = job_id
        if lane_group is not None:
            query["lane_group"] = lane_group

        doc = await self._retry(
            "claim_next_pending_lane_chunk",
            lambda: self.lane_chunks.find_one_and_update(
                query,
                {
                    "$set": {
                        "status": "claimed",
                        "worker_id": int(worker_id),
                        "lease_until": now + timedelta(seconds=lease_seconds),
                        "updated_at": now,
                    },
                    "$inc": {"attempts": 1},
                },
                sort=[("from_id", ASCENDING)],
                return_document=ReturnDocument.AFTER,
            ),
        )
        if doc is not None:
            log.info(
                "[lane_chunk_claimed] job=%s lane=%s group=%s worker=%s range=%s-%s attempt=%s",
                doc.get("job_id"),
                int(lane_id),
                doc.get("lane_group"),
                int(worker_id),
                doc.get("from_id"),
                doc.get("to_id"),
                doc.get("attempts"),
            )
        return doc

    async def renew_lane_chunk_lease(
        self,
        chunk_id: Any,
        worker_id: int,
        lease_seconds: int = 300,
    ) -> bool:
        """Renew lease_until with fenced ownership check on lane_chunks."""
        res = await self._retry(
            "renew_lane_chunk_lease",
            lambda: self.lane_chunks.update_one(
                {"_id": chunk_id, "worker_id": int(worker_id), "status": "claimed"},
                {"$set": {"lease_until": utcnow() + timedelta(seconds=lease_seconds), "updated_at": utcnow()}},
            ),
        )
        return bool(res.matched_count > 0)

    async def save_partial_and_release_lane_chunk(
        self,
        chunk_id: Any,
        worker_id: int,
        *,
        sent_msg_ids: list[int],
        remaining_msg_ids: list[int],
        error: str | None = None,
        sent_pairs: list[dict[str, int]] | None = None,
    ) -> bool:
        """Persist per-message progress on FloodWait and release remaining range to pending."""
        if not remaining_msg_ids:
            return await self.complete_lane_chunk(
                chunk_id,
                worker_id=worker_id,
                sent_msg_ids=sent_msg_ids,
                failed_msg_ids=[],
                error=None,
                sent_pairs=sent_pairs,
            )
        update_doc: dict[str, Any] = {
            "$set": {
                "status": "pending",
                "worker_id": None,
                "lease_until": None,
                "msg_ids": [int(m) for m in remaining_msg_ids],
                "from_id": int(min(remaining_msg_ids)),
                "to_id": int(max(remaining_msg_ids)),
                "error": error,
                "updated_at": utcnow(),
            }
        }
        push_doc: dict[str, Any] = {}
        if sent_msg_ids:
            push_doc["sent_msg_ids"] = {"$each": [int(m) for m in sent_msg_ids]}
        if sent_pairs:
            push_doc["sent_pairs"] = {"$each": sent_pairs}
        if push_doc:
            update_doc["$push"] = push_doc
        res = await self._retry(
            "save_partial_and_release_lane_chunk",
            lambda: self.lane_chunks.update_one(
                {"_id": chunk_id, "worker_id": int(worker_id), "status": "claimed"},
                update_doc,
            ),
        )
        return bool(res.matched_count > 0)

    async def complete_lane_chunk(
        self,
        chunk_id: Any,
        *,
        worker_id: int,
        sent_msg_ids: list[int],
        failed_msg_ids: list[int],
        error: str | None = None,
        mark_failed: bool = False,
        pin_ok: int = 0,
        pin_failed: int = 0,
        pin_error: str | None = None,
        sent_pairs: list[dict[str, int]] | None = None,
    ) -> bool:
        """Atomically complete a claimed lane_chunk (fenced on worker_id & status='claimed')."""
        status = "failed" if mark_failed else "done"
        set_doc: dict[str, Any] = {
            "status": status,
            "lease_until": None,
            "failed_msg_ids": [int(m) for m in failed_msg_ids],
            "error": error,
            "updated_at": utcnow(),
        }
        if pin_ok:
            set_doc["pin_ok"] = int(pin_ok)
        if pin_failed:
            set_doc["pin_failed"] = int(pin_failed)
        if pin_error is not None:
            set_doc["pin_error"] = pin_error
        update_doc: dict[str, Any] = {"$set": set_doc}
        push_doc: dict[str, Any] = {}
        if sent_msg_ids:
            push_doc["sent_msg_ids"] = {"$each": [int(m) for m in sent_msg_ids]}
        if sent_pairs:
            push_doc["sent_pairs"] = {"$each": sent_pairs}
        if push_doc:
            update_doc["$push"] = push_doc
        res = await self._retry(
            "complete_lane_chunk",
            lambda: self.lane_chunks.update_one(
                {"_id": chunk_id, "worker_id": int(worker_id), "status": "claimed"},
                update_doc,
            ),
        )
        return bool(res.matched_count > 0)

    async def release_lane_chunk_to_pending(
        self,
        chunk_id: Any,
        *,
        worker_id: int | None = None,
        error: str | None = None,
    ) -> bool:
        """Release a claimed lane chunk back to pending (fenced when worker_id given)."""
        filt: dict[str, Any] = {"_id": chunk_id}
        if worker_id is not None:
            filt["worker_id"] = int(worker_id)
            filt["status"] = "claimed"
        upd: dict[str, Any] = {
            "status": "pending",
            "worker_id": None,
            "lease_until": None,
            "updated_at": utcnow(),
        }
        if error is not None:
            upd["error"] = error
        res = await self._retry(
            "release_lane_chunk_to_pending",
            lambda: self.lane_chunks.update_one(filt, {"$set": upd}),
        )
        return bool(res.matched_count > 0)

    async def reclaim_expired_lane_leases(self) -> int:
        """Reclaim any claimed lane_chunks whose lease_until has expired."""
        now = utcnow()
        expired = await self._retry(
            "find_expired_lane_leases",
            lambda: self.lane_chunks.find(
                {"status": "claimed", "lease_until": {"$lt": now}}
            ).to_list(length=None),
        )
        count = 0
        for ch in expired:
            updated = await self._retry(
                "reclaim_one_lane_lease",
                lambda cid=ch["_id"]: self.lane_chunks.find_one_and_update(
                    {"_id": cid, "status": "claimed", "lease_until": {"$lt": utcnow()}},
                    {
                        "$set": {
                            "status": "pending",
                            "worker_id": None,
                            "lease_until": None,
                            "updated_at": utcnow(),
                        }
                    },
                    return_document=ReturnDocument.AFTER,
                ),
            )
            if updated is not None:
                count += 1
                log.warning(
                    "[lane_lease_expired] job=%s lane=%s worker=%s range=%s-%s",
                    ch.get("job_id"),
                    ch.get("lane_id"),
                    ch.get("worker_id"),
                    ch.get("from_id"),
                    ch.get("to_id"),
                )
        return count

    async def list_active_lane_snapshots(self, running_main_job_ids: set[str]) -> list[dict[str, Any]]:
        """Aggregate active pending/claimed lane workloads across MAIN and CLONE groups."""
        docs = await self._retry(
            "list_active_lane_chunks",
            lambda: self.lane_chunks.find({"status": {"$in": ["pending", "claimed"]}}).to_list(length=None),
        )
        grouped: dict[tuple[str, int, str], dict[str, Any]] = {}
        for d in docs:
            group = str(d.get("lane_group") or "main")
            jid = str(d["job_id"])
            if group == "main" and jid not in running_main_job_ids:
                continue
            lid = int(d["lane_id"])
            key = (group, lid, jid) if group == "main" else (group, lid, "__clone__")
            entry = grouped.get(key)
            if entry is None:
                entry = {
                    "lane_id": lid,
                    "lane_group": group,
                    "job_id": jid,
                    "mode": str(d.get("mode") or ("ordered" if group == "clone" else "fast")),
                    "chat_type": str(d.get("chat_type") or "channel"),
                    "backlog_chunks": 0,
                    "claimed_chunks": 0,
                    "busy_bots": set(),
                    "account_id": d.get("account_id"),
                    "main_channel_id": d.get("main_channel_id"),
                }
                grouped[key] = entry
            if d.get("status") == "pending":
                entry["backlog_chunks"] += 1
            elif d.get("status") == "claimed":
                entry["claimed_chunks"] += 1
                if d.get("worker_id") is not None:
                    entry["busy_bots"].add(int(d["worker_id"]))
        return list(grouped.values())

    async def enqueue_clone_lane_chunks(
        self,
        *,
        clone_channel_id: int,
        main_channel_id: int,
        account_id: int,
        main_title: str,
        start_id: int,
        end_id: int,
        chunk_size: int = 10,
        auto_pin: bool = False,
    ) -> int:
        """Generate ordered ascending lane_chunks from main -> clone preserving contiguous order."""
        if end_id < start_id:
            return 0
        existing = await self._retry(
            "find_existing_clone_chunks",
            lambda: self.lane_chunks.find(
                {
                    "lane_group": "clone",
                    "lane_id": int(clone_channel_id),
                    "status": {"$in": ["pending", "claimed"]},
                },
                {"from_id": 1, "to_id": 1},
            ).to_list(length=None),
        )
        max_queued_to = max((int(e["to_id"]) for e in existing), default=start_id - 1)
        gen_start = max(int(start_id), max_queued_to + 1)
        if gen_start > end_id:
            return 0

        now = utcnow()
        docs: list[dict[str, Any]] = []
        base_job_id = f"cl_{abs(int(clone_channel_id))}"
        ch_doc = await self.get_channel(int(main_channel_id))
        chat_type = str((ch_doc.get("type") if ch_doc else None) or "channel")
        idx = 0
        for s in range(gen_start, int(end_id) + 1, max(1, int(chunk_size))):
            e = min(s + max(1, int(chunk_size)) - 1, int(end_id))
            docs.append(
                {
                    "job_id": base_job_id,
                    "lane_id": int(clone_channel_id),
                    "lane_group": "clone",
                    "chat_type": chat_type,
                    "account_id": int(account_id),
                    "main_channel_id": int(main_channel_id),
                    "mode": "ordered",
                    "source": int(main_channel_id),
                    "source_title": main_title,
                    "caption": None,
                    "auto_pin": bool(auto_pin),
                    "chunk_index": idx,
                    "from_id": s,
                    "to_id": e,
                    "msg_ids": list(range(s, e + 1)),
                    "status": "pending",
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
            idx += 1
        if docs:
            await self._retry("insert_clone_lane_chunks", lambda: self.lane_chunks.insert_many(docs))
        return len(docs)

    async def cancel_clone_lane_chunks(self, clone_channel_id: int) -> int:
        """Delete pending clone_lane chunks for clone_channel_id (e.g. pause/unlink/remove)."""
        res = await self._retry(
            "cancel_clone_lane_chunks",
            lambda: self.lane_chunks.delete_many(
                {"lane_group": "clone", "lane_id": int(clone_channel_id), "status": "pending"}
            ),
        )
        return int(res.deleted_count)

    # ------------------------------------------------------------------
    # Clone Sync State Machine (clone_links)
    # ------------------------------------------------------------------
    async def upsert_clone_link(
        self,
        *,
        account_id: int,
        main_channel_id: int,
        main_title: str,
        clone_channel_id: int,
        clone_title: str,
        state: str = "creating",
        cursor_main_id: int = 0,
        head_main_id: int = 0,
        origin: str = "created",
        clone_job: str | None = None,
    ) -> dict[str, Any]:
        """Insert or update a clone_links record keyed by clone_channel_id."""
        now = utcnow()
        cid = int(clone_channel_id)
        aid = int(account_id)
        mid = int(main_channel_id)
        # Clear any placeholder awaiting_choice row for the same (account, main) or clone_job
        await self._retry(
            "clear_awaiting_placeholder",
            lambda: self.clone_links.delete_many(
                {
                    "account_id": aid,
                    "main_channel_id": mid,
                    "state": "awaiting_choice",
                    "clone_channel_id": None,
                }
            ),
        )
        set_doc: dict[str, Any] = {
            "account_id": aid,
            "main_channel_id": mid,
            "main_title": main_title,
            "clone_title": clone_title,
            "state": state,
            "origin": origin,
            "cursor_main_id": int(cursor_main_id),
            "head_main_id": int(head_main_id),
            "total": int(head_main_id),
            "updated_at": now,
        }
        if clone_job is not None:
            set_doc["clone_job"] = clone_job
        return await self._retry(
            "upsert_clone_link",
            lambda: self.clone_links.find_one_and_update(
                {"clone_channel_id": cid},
                {
                    "$set": set_doc,
                    "$setOnInsert": {
                        "clone_channel_id": cid,
                        "copied": 0,
                        "error_reason": None,
                        "approve_only": False,
                        "created_at": now,
                    },
                },
                upsert=True,
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def upsert_awaiting_clone_link(
        self,
        *,
        account_id: int,
        main_channel_id: int,
        main_title: str,
        clone_job: str,
        candidates: list[dict[str, Any]] | None = None,
        pending_candidate_id: int | None = None,
        pending_msg_count: int = 0,
    ) -> dict[str, Any]:
        """Store an awaiting_choice state row in clone_links without assigning clone_channel_id yet."""
        now = utcnow()
        aid = int(account_id)
        mid = int(main_channel_id)
        return await self._retry(
            "upsert_awaiting_clone_link",
            lambda: self.clone_links.find_one_and_update(
                {"account_id": aid, "main_channel_id": mid, "clone_job": str(clone_job)},
                {
                    "$set": {
                        "account_id": aid,
                        "main_channel_id": mid,
                        "main_title": main_title,
                        "clone_title": main_title,
                        "clone_job": str(clone_job),
                        "state": "awaiting_choice",
                        "origin": "connected",
                        "candidates": list(candidates or []),
                        "pending_candidate_id": int(pending_candidate_id) if pending_candidate_id is not None else None,
                        "pending_msg_count": int(pending_msg_count),
                        "cursor_main_id": 0,
                        "head_main_id": 0,
                        "total": 0,
                        "updated_at": now,
                    },
                    "$setOnInsert": {
                        "copied": 0,
                        "error_reason": None,
                        "approve_only": False,
                        "created_at": now,
                    },
                },
                upsert=True,
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def get_clone_link(self, clone_channel_id: int) -> dict[str, Any] | None:
        """Fetch clone_links row by clone_channel_id."""
        return await self._retry(
            "get_clone_link",
            lambda: self.clone_links.find_one({"clone_channel_id": int(clone_channel_id)}),
        )

    async def list_clone_links(
        self,
        account_id: int | None = None,
        *,
        states: list[str] | None = None,
        require_channel_id: bool = False,
    ) -> list[dict[str, Any]]:
        """Return clone_links rows filtered optionally by account_id and/or state list."""
        query: dict[str, Any] = {}
        if account_id is not None:
            query["account_id"] = int(account_id)
        if states is not None:
            query["state"] = {"$in": list(states)}
        if require_channel_id:
            query["clone_channel_id"] = {"$ne": None}
        return await self._retry(
            "list_clone_links",
            lambda: self.clone_links.find(query).sort("clone_title", ASCENDING).to_list(length=None),
        )

    async def list_clone_links_page(
        self,
        account_id: int,
        page: int,
        page_size: int = 8,
    ) -> tuple[list[dict[str, Any]], int, int, int]:
        """Return (clones_on_page, clamped_page, total_pages, total_count) for account_id."""
        all_docs = await self.list_clone_links(account_id=account_id, require_channel_id=True)
        total = len(all_docs)
        total_pages = max(1, (total + page_size - 1) // page_size)
        clamped = max(0, min(page, total_pages - 1))
        start = clamped * page_size
        return all_docs[start : start + page_size], clamped, total_pages, total

    async def update_clone_link(self, clone_channel_id: int, **fields: Any) -> dict[str, Any] | None:
        """Update arbitrary fields on clone_links row keyed by clone_channel_id."""
        upd = dict(fields)
        upd["updated_at"] = utcnow()
        return await self._retry(
            "update_clone_link",
            lambda: self.clone_links.find_one_and_update(
                {"clone_channel_id": int(clone_channel_id)},
                {"$set": upd},
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def bump_clone_head(self, main_channel_id: int, latest_msg_id: int) -> int:
        """Advance head_main_id (and downgrade live -> catching_up if new msgs arrived) for clones of main."""
        mid = int(latest_msg_id)
        if mid <= 0:
            return 0
        links = await self._retry(
            "find_clones_for_head_bump",
            lambda: self.clone_links.find(
                {
                    "main_channel_id": int(main_channel_id),
                    "state": {"$in": ["creating", "promoting", "catching_up", "live", "paused"]},
                }
            ).to_list(length=None),
        )
        updated = 0
        now = utcnow()
        for lnk in links:
            cur_head = int(lnk.get("head_main_id") or 0)
            if mid > cur_head:
                cur_cursor = int(lnk.get("cursor_main_id") or 0)
                cur_state = str(lnk.get("state") or "catching_up")
                new_state = "catching_up" if (cur_state == "live" and mid > cur_cursor) else cur_state
                await self._retry(
                    "bump_one_clone_head",
                    lambda cid=lnk["clone_channel_id"], ns=new_state: self.clone_links.update_one(
                        {"clone_channel_id": cid},
                        {
                            "$set": {
                                "head_main_id": mid,
                                "total": mid,
                                "state": ns,
                                "updated_at": now,
                            }
                        },
                    ),
                )
                updated += 1
        return updated

    async def advance_clone_cursor(
        self,
        clone_channel_id: int,
        new_cursor: int,
        copied_delta: int = 0,
    ) -> dict[str, Any] | None:
        """Advance cursor_main_id up to confirmed chunk boundary and promote catching_up -> live when level."""
        lnk = await self.get_clone_link(clone_channel_id)
        if lnk is None:
            return None
        cur_cursor = int(lnk.get("cursor_main_id") or 0)
        head = int(lnk.get("head_main_id") or 0)
        next_cursor = max(cur_cursor, int(new_cursor))
        cur_state = str(lnk.get("state") or "catching_up")
        next_state = cur_state
        if cur_state == "catching_up" and next_cursor >= head:
            next_state = "live"
        elif cur_state == "live" and next_cursor < head:
            next_state = "catching_up"
        return await self._retry(
            "advance_clone_cursor",
            lambda: self.clone_links.find_one_and_update(
                {"clone_channel_id": int(clone_channel_id)},
                {
                    "$set": {
                        "cursor_main_id": next_cursor,
                        "state": next_state,
                        "updated_at": utcnow(),
                    },
                    "$inc": {"copied": int(copied_delta)},
                },
                return_document=ReturnDocument.AFTER,
            ),
        )

    async def delete_clone_link(self, clone_channel_id: int) -> None:
        """Delete a clone_links record without deleting the Telegram channel."""
        await self._retry(
            "delete_clone_link",
            lambda: self.clone_links.delete_one({"clone_channel_id": int(clone_channel_id)}),
        )
