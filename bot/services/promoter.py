"""User-session promotion and demotion of worker bots in destination channels."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from pyrogram import Client, errors
from pyrogram.types import ChatPrivileges

from bot.config import Config
from bot.db import Database
from bot.security import redact_secrets
from bot.services.clients import UserSessionPool, resolve_channel_safely
from bot.utils.flood import with_flood_wait

log = logging.getLogger(__name__)

# Full worker privileges required in channels (note: Telegram channel pinning requires can_edit_messages)
WORKER_PRIVILEGES = ChatPrivileges(
    can_manage_chat=True,
    can_post_messages=True,
    can_edit_messages=True,
    can_delete_messages=True,
    can_pin_messages=True,
)

# Config Workers privileges: identical full worker channel rights
CONFIG_WORKERS_PRIVILEGES = WORKER_PRIVILEGES

# All flags False to revoke admin rights cleanly without banning
REVOKE_PRIVILEGES = ChatPrivileges(
    can_manage_chat=False,
    can_post_messages=False,
    can_delete_messages=False,
    can_pin_messages=False,
)


class PromoterService:
    """Promotes and revokes worker bot admin rights via active user sessions."""

    def __init__(
        self,
        db: Database,
        user_sessions: UserSessionPool,
        config: Config | None = None,
    ) -> None:
        self.db = db
        self.user_sessions = user_sessions
        self.config = config
        self._promote_interval = float(config.promote_interval) if config is not None else 0.0
        self._promote_lock = asyncio.Lock()
        self._last_promote_ts: float | None = None

    async def _wait_promote_slot(self) -> None:
        """Space consecutive admin-promotion calls by PROMOTE_INTERVAL (default 3s)."""
        if self._promote_interval <= 0.0:
            return
        async with self._promote_lock:
            if self._last_promote_ts is not None:
                rem = self._promote_interval - (time.monotonic() - self._last_promote_ts)
                if rem > 0:
                    await asyncio.sleep(rem)
            self._last_promote_ts = time.monotonic()

    @staticmethod
    def _bot_peer_ref(bot_doc: dict[str, Any]) -> int | str:
        """Prefer @username when resolving a bot from a user session to avoid PeerIdInvalid."""
        username = (bot_doc.get("username") or "").strip().lstrip("@")
        if username:
            return f"@{username}"
        return int(bot_doc["bot_id"])

    async def promote_bot_with_session(
        self,
        session: Client,
        bot_doc: dict[str, Any],
        channel_id: int,
        *,
        privileges: ChatPrivileges = WORKER_PRIVILEGES,
        record_dest: bool = True,
        session_role: str = "owner",
    ) -> tuple[bool, str | None]:
        """Promote one worker bot in one channel using a specific user session.

        Returns (True, None) on success or (False, human_reason) on failure.
        """
        bot_ref = self._bot_peer_ref(bot_doc)
        bot_name = bot_doc.get("name") or str(bot_doc.get("bot_id"))
        is_backup = session_role == "backup"
        try:
            await self._wait_promote_slot()
            await resolve_channel_safely(session, channel_id)
            try:
                await with_flood_wait(
                    lambda: session.resolve_peer(bot_ref),
                    method="resolve_peer",
                    chat_id=channel_id,
                    bot_name=bot_name,
                )
            except Exception:
                pass
            await with_flood_wait(
                lambda: session.promote_chat_member(
                    chat_id=channel_id,
                    user_id=bot_ref,
                    privileges=privileges,
                ),
                method="promote_chat_member",
                chat_id=channel_id,
                bot_name=bot_name,
            )
            if record_dest:
                await self.db.add_bot_admin_channel(int(bot_doc["bot_id"]), int(channel_id))
            return True, None
        except errors.ChatAdminRequired:
            return False, (
                "Backup account is not admin of the clone channel"
                if is_backup
                else "Owner session is not admin with add-admins right"
            )
        except errors.ChatAdminInviteRequired:
            return False, (
                "Backup account lacks add-admins right in clone channel"
                if is_backup
                else "Owner session cannot add admins in this channel"
            )
        except errors.ChannelPrivate:
            return False, (
                "Backup account lost access to the clone channel"
                if is_backup
                else "Owner session is not a member of this channel"
            )
        except errors.UserAdminInvalid:
            return False, "Bot cannot be promoted here (UserAdminInvalid)"
        except errors.PeerIdInvalid:
            return False, "Could not resolve channel or bot peer"
        except errors.RPCError as exc:
            return False, redact_secrets(getattr(exc, "MESSAGE", None) or str(exc))
        except Exception as exc:
            return False, redact_secrets(str(exc))

    async def promote_bot_in_channel_detailed(
        self,
        bot_doc: dict[str, Any],
        channel_id: int,
        *,
        privileges: ChatPrivileges = WORKER_PRIVILEGES,
        record_dest: bool = True,
    ) -> tuple[bool, str | None]:
        """Promote/revoke one worker bot in a destination using ONLY the OWNER session."""
        owner_sess = self.user_sessions.get_owner_session()
        if owner_sess is None:
            return False, "No owner session configured (run Setup first)"
        return await self.promote_bot_with_session(
            owner_sess,
            bot_doc,
            int(channel_id),
            privileges=privileges,
            record_dest=record_dest,
            session_role="owner",
        )

    async def promote_bot_in_channel(self, bot_doc: dict[str, Any], channel_id: int) -> bool:
        """Promote one worker bot in one destination channel using ONLY the owner session."""
        ok, _ = await self.promote_bot_in_channel_detailed(bot_doc, int(channel_id))
        return ok

    async def promote_bot_everywhere(self, bot_doc: dict[str, Any]) -> tuple[int, int]:
        """Promote one worker bot in destinations (OWNER session ONLY) and clones (OWN backup session ONLY)."""
        channels = await self.db.list_channels()
        if not channels:
            return 0, 0
        ok_ids: list[int] = []
        owner_sess = self.user_sessions.get_owner_session()
        for ch in channels:
            cid = int(ch["channel_id"])
            if owner_sess is not None:
                ok, reason = await self.promote_bot_with_session(
                    owner_sess,
                    bot_doc,
                    cid,
                    privileges=WORKER_PRIVILEGES,
                    record_dest=False,
                    session_role="owner",
                )
                if ok:
                    ok_ids.append(cid)
                else:
                    log.warning("Owner promotion of bot %s in channel %s failed: %s", bot_doc.get("bot_id"), cid, reason)

            # Backup clones MUST be promoted by their OWN backup account session ONLY (never owner)
            for acc_id_str, clone_id in (ch.get("clones") or {}).items():
                acc_id = int(acc_id_str)
                clone_cid = int(clone_id)
                sess = self.user_sessions.get_session(acc_id)
                if sess is None:
                    reason = "Backup account session unavailable for clone promotion"
                    await self.db.upsert_account_task(
                        acc_id,
                        "mirror",
                        state="error",
                        error_id="CLONE_PROMOTE_FAILED",
                        error_text=reason,
                        now_text=reason,
                        resumable=True,
                    )
                    continue
                ok_clone, clone_reason = await self.promote_bot_with_session(
                    sess,
                    bot_doc,
                    clone_cid,
                    privileges=WORKER_PRIVILEGES,
                    record_dest=False,
                    session_role="backup",
                )
                if not ok_clone:
                    reason_text = clone_reason or "Backup account failed to promote worker in clone channel"
                    log.warning(
                        "Backup account %s failed promoting bot %s in clone %s: %s",
                        acc_id,
                        bot_doc.get("bot_id"),
                        clone_cid,
                        reason_text,
                    )
                    await self.db.upsert_account_task(
                        acc_id,
                        "mirror",
                        state="error",
                        error_id="CLONE_PROMOTE_FAILED",
                        error_text=reason_text,
                        now_text=reason_text,
                        resumable=True,
                    )
        await self.db.update_bot_admin_channels(int(bot_doc["bot_id"]), ok_ids)
        return len(ok_ids), len(channels)

    async def promote_all_bots_in_channels(
        self,
        channel_ids: list[int],
        *,
        skip_already_promoted: bool = False,
    ) -> tuple[int, int]:
        """Promote ALL registered worker bots in destination channels using ONLY the OWNER session."""
        ok, total, _ = await self.promote_all_bots_in_channels_detailed(
            channel_ids,
            skip_already_promoted=skip_already_promoted,
        )
        return ok, total

    async def promote_all_bots_in_channels_detailed(
        self,
        channel_ids: list[int],
        *,
        skip_already_promoted: bool = False,
    ) -> tuple[int, int, list[str]]:
        """Promote ALL registered bots in destination channels via OWNER session ONLY and return failure lines."""
        bots = await self.db.list_bots(enabled_only=False)
        if not bots or not channel_ids:
            return 0, 0, []
        owner_sess = self.user_sessions.get_owner_session()
        success = 0
        total = 0
        failures: list[str] = []
        for cid in channel_ids:
            cid_int = int(cid)
            for bot_doc in bots:
                if skip_already_promoted and cid_int in (bot_doc.get("admin_in") or []):
                    continue
                total += 1
                if owner_sess is None:
                    failures.append(f"{bot_doc.get('name') or bot_doc['bot_id']} in {cid_int}: Run Setup first")
                    continue
                ok, reason = await self.promote_bot_with_session(
                    owner_sess,
                    bot_doc,
                    cid_int,
                    privileges=WORKER_PRIVILEGES,
                    record_dest=True,
                    session_role="owner",
                )
                if ok:
                    success += 1
                else:
                    failures.append(
                        f"{bot_doc.get('name') or bot_doc['bot_id']} in {cid_int}: {reason or 'Failed'}"
                    )
        return success, total, failures

    async def revoke_bot_everywhere(self, bot_doc: dict[str, Any]) -> tuple[int, int]:
        """Revoke a bot's admin rights across saved destinations using ONLY the owner session."""
        channels = await self.db.list_channels()
        target_ids = sorted(
            {int(c["channel_id"]) for c in channels}
            | {int(cid) for cid in (bot_doc.get("admin_in") or [])}
        )
        owner_sess = self.user_sessions.get_owner_session()
        if owner_sess is None:
            return 0, len(target_ids)
        ok_count = 0
        for cid in target_ids:
            ok, _ = await self.promote_bot_with_session(
                owner_sess,
                bot_doc,
                cid,
                privileges=REVOKE_PRIVILEGES,
                record_dest=False,
                session_role="owner",
            )
            if ok:
                ok_count += 1
        return ok_count, len(target_ids)

    async def revoke_all_bots_in_channel(self, channel_id: int) -> int:
        """Revoke all worker bots' admin rights in a disconnected destination via OWNER session ONLY."""
        owner_sess = self.user_sessions.get_owner_session()
        if owner_sess is None:
            return 0
        bots = await self.db.list_bots(enabled_only=False)
        ok_count = 0
        for bot_doc in bots:
            ok, _ = await self.promote_bot_with_session(
                owner_sess,
                bot_doc,
                int(channel_id),
                privileges=REVOKE_PRIVILEGES,
                record_dest=False,
                session_role="owner",
            )
            if ok:
                ok_count += 1
        return ok_count

    async def ensure_session_joined_channel(
        self,
        target_session: Client,
        channel_id: int,
    ) -> bool:
        """Ensure a backup user session is a member of channel_id via OWNER session invite link if private."""
        try:
            await resolve_channel_safely(target_session, channel_id)
            return True
        except Exception:
            pass

        owner_session = self.user_sessions.get_owner_session()
        if owner_session is None or owner_session is target_session:
            return False
        try:
            chat = await resolve_channel_safely(owner_session, channel_id)
            invite_link = getattr(chat, "invite_link", None)
            if not invite_link:
                invite_link = await with_flood_wait(
                    lambda: owner_session.export_chat_invite_link(channel_id)
                )
            if invite_link:
                await with_flood_wait(lambda: target_session.join_chat(invite_link))
                return True
        except errors.UserAlreadyParticipant:
            return True
        except Exception as exc:
            log.debug(
                "Could not join backup session into %s: %s",
                channel_id,
                redact_secrets(str(exc)),
            )
        return False
