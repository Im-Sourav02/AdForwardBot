"""Batch message deletion (destinations, clones, original source) and job-details cleanup."""

from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

from pyrogram import Client, enums

from bot.config import Config
from bot.db import Database
from bot.services.clients import UserSessionPool, WorkerPool
from bot.services.logger import LogService
from bot.ui.sender import edit_ui
from bot.utils.flood import DestinationRateLimiter, format_rpc_error, with_flood_wait
from bot.utils.fonts import esc

log = logging.getLogger(__name__)


@dataclass(slots=True)
class DeleteSummary:
    """Computed target counts for Delete Menu confirmation."""

    total_messages: int
    total_channels: int
    per_chat_ids: dict[int, list[int]]
    clone_account_by_chat: dict[int, int]
    source_msg_ids: list[int]


@dataclass(slots=True)
class DeleteResult:
    """Summary of executed deletions across copies, source originals, and details."""

    copied_deleted: int = 0
    copied_failed: int = 0
    source_deleted: int = 0
    source_total: int = 0
    source_failed: int = 0
    source_error: str | None = None
    details_deleted: bool = False


def _has_delete_privilege(member: Any) -> bool:
    """Return True if a ChatMember object grants message deletion rights."""
    if member is None:
        return False
    status = getattr(member, "status", None)
    if status == enums.ChatMemberStatus.OWNER:
        return True
    if status == enums.ChatMemberStatus.ADMINISTRATOR:
        privs = getattr(member, "privileges", None)
        return bool(privs and getattr(privs, "can_delete_messages", False))
    return False


class DeletionService:
    """Executes safe, batched deletion of forwarded copies, source originals, and/or job metadata."""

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
        self._delete_limiter = DestinationRateLimiter(float(config.delete_rate_limit_seconds))

    async def summarize_deletion(self, job_id: str) -> DeleteSummary:
        """Aggregate forwarded message IDs (destinations + clones) and completed source IDs."""
        chunks = await self.db.get_job_chunks(job_id)
        per_chat_seen: dict[int, set[int]] = defaultdict(set)
        per_chat_ids: dict[int, list[int]] = defaultdict(list)
        clone_account_by_chat: dict[int, int] = {}

        for ch in chunks:
            for entry in ch.get("sent") or []:
                dest_id = int(entry["dest_id"])
                for mid in entry.get("msg_ids") or []:
                    m_int = int(mid)
                    if m_int not in per_chat_seen[dest_id]:
                        per_chat_seen[dest_id].add(m_int)
                        per_chat_ids[dest_id].append(m_int)

                for clone in entry.get("clones") or []:
                    clone_cid = int(clone["channel_id"])
                    clone_account_by_chat[clone_cid] = int(clone["account_id"])
                    for mid in clone.get("msg_ids") or []:
                        m_int = int(mid)
                        if m_int not in per_chat_seen[clone_cid]:
                            per_chat_seen[clone_cid].add(m_int)
                            per_chat_ids[clone_cid].append(m_int)

        # Also gather clone message IDs mirrored via the cursor-based clone_lane engine
        for dest_id, dest_msg_ids in list(per_chat_ids.items()):
            if not dest_msg_ids:
                continue
            dest_msg_set = set(dest_msg_ids)
            clone_docs = await self.db._retry(
                "find_clone_chunks_for_delete",
                lambda d_id=dest_id: self.db.lane_chunks.find(
                    {"lane_group": "clone", "main_channel_id": int(d_id), "sent_pairs": {"$exists": True, "$ne": []}},
                    {"lane_id": 1, "account_id": 1, "sent_pairs": 1},
                ).to_list(length=None),
            )
            for cd in clone_docs:
                cl_cid = int(cd["lane_id"])
                if cd.get("account_id") is not None:
                    clone_account_by_chat[cl_cid] = int(cd["account_id"])
                for pair in cd.get("sent_pairs") or []:
                    if int(pair.get("main_id", -1)) in dest_msg_set:
                        cl_mid = int(pair.get("clone_id", 0))
                        if cl_mid > 0 and cl_mid not in per_chat_seen[cl_cid]:
                            per_chat_seen[cl_cid].add(cl_mid)
                            per_chat_ids[cl_cid].append(cl_mid)

        source_msg_ids = await self.db.get_completed_source_msg_ids(job_id)
        total_msgs = sum(len(ids) for ids in per_chat_ids.values())
        return DeleteSummary(
            total_messages=total_msgs,
            total_channels=len(per_chat_ids),
            per_chat_ids=dict(per_chat_ids),
            clone_account_by_chat=clone_account_by_chat,
            source_msg_ids=source_msg_ids,
        )

    async def check_source_delete_permission(
        self,
        source_id: int,
        *,
        sender: str = "bots",
        account_id: int | None = None,
        allow_owner_fallback: bool = False,
    ) -> bool:
        """Verify whether the deletion sender has delete rights in source_id."""
        candidates = await self._source_delete_candidates(
            source_id=source_id,
            sender=sender,
            account_id=account_id,
            allow_owner_fallback=allow_owner_fallback,
        )
        for client, label in candidates:
            try:
                member = await with_flood_wait(
                    lambda c=client: c.get_chat_member(source_id, "me"),
                    method="get_chat_member",
                    chat_id=source_id,
                    bot_name=label,
                )
                if _has_delete_privilege(member):
                    return True
            except Exception as exc:
                log.debug("Source permission check failed for %s in %s: %s", label, source_id, format_rpc_error(exc))
                continue
        return False

    async def execute_deletion_full(
        self,
        job: dict[str, Any],
        progress_message: Any,
        *,
        actor_label: str = "admin",
    ) -> DeleteResult:
        """Delete Forwarded Messages, then Source Messages, then Forward Details.

        NEVER deletes admins, bots, channels, or accounts.
        """
        job_id = job["job_id"]
        sel = job.get("delete_selection") or {}
        delete_messages = bool(sel.get("messages", False))
        delete_source = bool(sel.get("source", False))
        delete_details = bool(sel.get("details", False))

        result = DeleteResult()
        summary = await self.summarize_deletion(job_id) if (delete_messages or delete_source) else None

        batch_size = self.config.delete_batch_size  # 100
        edit_interval = float(self.config.progress_edit_interval_seconds)  # 10s
        last_edit_ts = 0.0
        last_text = ""

        async def _maybe_edit(text: str, *, force: bool = False) -> None:
            nonlocal last_edit_ts, last_text
            if text == last_text:
                return
            now = time.monotonic()
            if force or (now - last_edit_ts >= edit_interval):
                await edit_ui(progress_message, text)
                last_edit_ts = now
                last_text = text

        # 1. Forwarded Messages (destinations + backup clones)
        if delete_messages and summary is not None:
            total = summary.total_messages
            processed = 0
            await _maybe_edit(f"<b>Deleting Forwarded Messages</b>\n\nProgress: <code>0 / {total}</code> (0%)", force=True)

            for chat_id, msg_ids in summary.per_chat_ids.items():
                candidates = await self._clients_for_chat(
                    chat_id,
                    summary.clone_account_by_chat.get(chat_id),
                )
                for i in range(0, len(msg_ids), batch_size):
                    batch = msg_ids[i : i + batch_size]
                    await self._delete_limiter.wait(chat_id)
                    ok, _ = await self._delete_batch_with_fallback(chat_id, batch, candidates)
                    if ok:
                        result.copied_deleted += len(batch)
                    else:
                        result.copied_failed += len(batch)
                    processed += len(batch)
                    pct = int((processed / total) * 100) if total else 100
                    await _maybe_edit(
                        f"<b>Deleting Forwarded Messages</b>\n\nProgress: <code>{processed} / {total}</code> ({pct}%)",
                        force=(processed == total),
                    )

        # 2. Source Messages (done chunks across all destinations only)
        if delete_source and summary is not None:
            source_id = int(job["source"])
            src_ids = summary.source_msg_ids
            result.source_total = len(src_ids)
            if src_ids:
                src_candidates = await self._source_delete_candidates(
                    source_id=source_id,
                    sender=str(job.get("sender") or "bots"),
                    account_id=job.get("account_id"),
                    allow_owner_fallback=bool(job.get("is_restricted") or job.get("use_user_reader")),
                )
                processed_s = 0
                await _maybe_edit(
                    f"<b>Deleting Source Messages</b>\n\nProgress: <code>0 / {len(src_ids)}</code> (0%)",
                    force=True,
                )
                for i in range(0, len(src_ids), batch_size):
                    batch = src_ids[i : i + batch_size]
                    await self._delete_limiter.wait(source_id)
                    ok, err = await self._delete_batch_with_fallback(source_id, batch, src_candidates)
                    if ok:
                        result.source_deleted += len(batch)
                    else:
                        result.source_failed += len(batch)
                        if err and not result.source_error:
                            result.source_error = err
                    processed_s += len(batch)
                    pct = int((processed_s / len(src_ids)) * 100)
                    await _maybe_edit(
                        f"<b>Deleting Source Messages</b>\n\nProgress: <code>{processed_s} / {len(src_ids)}</code> ({pct}%)",
                        force=(processed_s == len(src_ids)),
                    )

        # 3. Forward Details (always last because message IDs live in chunks)
        if delete_details:
            await self.db.delete_job_details(job_id)
            result.details_deleted = True

        # Log audit actions to log channel
        if self.logger_service is not None:
            src_title = job.get("source_title") or str(job.get("source"))
            parts: list[str] = []
            if delete_messages:
                parts.append(f"copies={result.copied_deleted}/{result.copied_deleted + result.copied_failed}")
            if delete_source:
                parts.append(f"source={result.source_deleted}/{result.source_total}")
            if delete_details:
                parts.append("details=removed")
            await self.logger_service.log_audit(
                f"Deletion executed on {esc(src_title)} ({job_id}) by {esc(actor_label)}: {', '.join(parts)}"
            )

        return result

    async def execute_deletion(
        self,
        job: dict[str, Any],
        progress_message: Any,
    ) -> tuple[int, int, bool]:
        """Backwards-compatible wrapper returning (copied_deleted, copied_failed, details_deleted)."""
        res = await self.execute_deletion_full(job, progress_message)
        return res.copied_deleted, res.copied_failed, res.details_deleted

    async def _source_delete_candidates(
        self,
        source_id: int | None = None,
        *,
        sender: str = "bots",
        account_id: int | None = None,
        allow_owner_fallback: bool = False,
    ) -> list[tuple[Client, str]]:
        """Return delete candidates strictly matching the sender chosen for deletion."""
        candidates: list[tuple[Client, str]] = []
        if str(sender or "bots") == "userbot":
            if account_id is not None:
                sess = self.user_sessions.get_session(int(account_id))
                if sess is not None:
                    candidates.append((sess, f"Userbot {account_id}"))
                return candidates
            owner_sess = self.user_sessions.get_owner_session()
            if owner_sess is not None:
                candidates.append((owner_sess, "OwnerSession"))
            return candidates

        bots = await self.db.list_bots(enabled_only=True)
        for b in bots:
            wc = self.worker_pool.get_client(int(b["bot_id"]))
            if wc is not None:
                candidates.append((wc, b.get("name") or f"Bot {b['bot_id']}"))
        if allow_owner_fallback:
            owner_sess = self.user_sessions.get_owner_session()
            if owner_sess is not None:
                candidates.append((owner_sess, "OwnerSession"))
        return candidates

    async def _clients_for_chat(
        self,
        chat_id: int,
        clone_account_id: int | None,
    ) -> list[tuple[Client, str]]:
        """Return ordered candidate clients capable of deleting messages in chat_id."""
        candidates: list[tuple[Client, str]] = []
        if clone_account_id is not None:
            acc = self.user_sessions.get_session(clone_account_id)
            if acc is not None:
                candidates.append((acc, f"Account {clone_account_id}"))
            bots = await self.db.list_bots(enabled_only=True)
            for b in bots:
                wc = self.worker_pool.get_client(int(b["bot_id"]))
                if wc is not None and all(c is not wc for c, _ in candidates):
                    candidates.append((wc, b.get("name") or f"Bot {b['bot_id']}"))
            return candidates

        bots = await self.db.list_bots(enabled_only=True)
        for b in bots:
            if chat_id in (b.get("admin_in") or []):
                wc = self.worker_pool.get_client(int(b["bot_id"]))
                if wc is not None:
                    candidates.append((wc, b.get("name") or f"Bot {b['bot_id']}"))
        for b in bots:
            wc = self.worker_pool.get_client(int(b["bot_id"]))
            if wc is not None and all(c is not wc for c, _ in candidates):
                candidates.append((wc, b.get("name") or f"Bot {b['bot_id']}"))
        for idx, us in enumerate(self.user_sessions.all_sessions()):
            if all(c is not us for c, _ in candidates):
                candidates.append((us, f"UserSession {idx}"))
        return candidates

    @staticmethod
    async def _delete_batch_with_fallback(
        chat_id: int,
        batch: list[int],
        candidates: list[tuple[Client, str]],
    ) -> tuple[bool, str | None]:
        last_err: str | None = None
        for client, label in candidates:
            try:
                await with_flood_wait(
                    lambda c=client: c.delete_messages(chat_id, batch),
                    method="delete_messages",
                    chat_id=chat_id,
                    bot_name=label,
                )
                return True, None
            except Exception as exc:
                last_err = format_rpc_error(exc)
                log.debug(
                    "delete_messages failed on chat %s with %s: %s",
                    chat_id,
                    label,
                    last_err,
                )
                continue
        return False, last_err or "No client with delete permission"
