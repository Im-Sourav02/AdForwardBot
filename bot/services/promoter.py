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

    async def _promote_with_any_session(
        self,
        channel_id: int,
        bot_doc: dict[str, Any],
        privileges: ChatPrivileges,
    ) -> bool:
        """Try active user sessions until one with promote rights updates the bot in channel_id."""
        sessions = self.user_sessions.all_sessions()
        if not sessions:
            log.warning("No active user session available to update admin rights in %s", channel_id)
            return False

        bot_ref = self._bot_peer_ref(bot_doc)
        for session in sessions:
            try:
                await self._wait_promote_slot()
                await resolve_channel_safely(session, channel_id)
                try:
                    await with_flood_wait(lambda: session.resolve_peer(bot_ref))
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
                    bot_name=bot_doc.get("name") or str(bot_doc.get("bot_id")),
                )
                return True
            except (
                errors.ChatAdminRequired,
                errors.ChatAdminInviteRequired,
                errors.ChannelPrivate,
                errors.UserAdminInvalid,
                errors.PeerIdInvalid,
            ) as exc:
                log.debug(
                    "Session failed promote/demote in %s for bot %s: %s",
                    channel_id,
                    bot_doc.get("bot_id"),
                    redact_secrets(str(exc)),
                )
                continue
            except errors.RPCError as exc:
                log.warning(
                    "RPCError promoting/demoting bot %s in %s: %s",
                    bot_doc.get("bot_id"),
                    channel_id,
                    redact_secrets(str(exc)),
                )
                continue
        return False

    async def promote_bot_with_session(
        self,
        session: Client,
        bot_doc: dict[str, Any],
        channel_id: int,
        *,
        privileges: ChatPrivileges = WORKER_PRIVILEGES,
        record_dest: bool = True,
    ) -> tuple[bool, str | None]:
        """Promote one worker bot in one channel using a specific user session.

        Returns (True, None) on success or (False, human_reason) on failure.
        """
        bot_ref = self._bot_peer_ref(bot_doc)
        bot_name = bot_doc.get("name") or str(bot_doc.get("bot_id"))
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
            return False, "User session lacks add-admins right in this channel"
        except errors.ChatAdminInviteRequired:
            return False, "User session cannot add admins in this channel"
        except errors.ChannelPrivate:
            return False, "User session is not a member of this channel"
        except errors.UserAdminInvalid:
            return False, "Bot cannot be promoted here (UserAdminInvalid)"
        except errors.PeerIdInvalid:
            return False, "Could not resolve channel or bot peer"
        except errors.RPCError as exc:
            return False, redact_secrets(getattr(exc, "MESSAGE", None) or str(exc))
        except Exception as exc:
            return False, redact_secrets(str(exc))

    async def promote_bot_in_channel(self, bot_doc: dict[str, Any], channel_id: int) -> bool:
        """Promote one worker bot in one destination channel and record in Mongo."""
        ok = await self._promote_with_any_session(int(channel_id), bot_doc, WORKER_PRIVILEGES)
        if ok:
            await self.db.add_bot_admin_channel(int(bot_doc["bot_id"]), int(channel_id))
        return ok

    async def promote_bot_everywhere(self, bot_doc: dict[str, Any]) -> tuple[int, int]:
        """Promote one worker bot in ALL saved destination channels and backup clones."""
        channels = await self.db.list_channels()
        if not channels:
            return 0, 0
        ok_ids: list[int] = []
        for ch in channels:
            cid = int(ch["channel_id"])
            if await self._promote_with_any_session(cid, bot_doc, WORKER_PRIVILEGES):
                ok_ids.append(cid)
            for acc_id_str, clone_id in (ch.get("clones") or {}).items():
                sess = self.user_sessions.get_session(int(acc_id_str))
                if sess is not None:
                    await self.promote_bot_with_session(
                        sess,
                        bot_doc,
                        int(clone_id),
                        privileges=WORKER_PRIVILEGES,
                        record_dest=False,
                    )
                else:
                    await self._promote_with_any_session(int(clone_id), bot_doc, WORKER_PRIVILEGES)
        await self.db.update_bot_admin_channels(int(bot_doc["bot_id"]), ok_ids)
        return len(ok_ids), len(channels)

    async def promote_all_bots_in_channels(
        self,
        channel_ids: list[int],
        *,
        skip_already_promoted: bool = False,
    ) -> tuple[int, int]:
        """Promote ALL registered worker bots in the given destination channels."""
        bots = await self.db.list_bots(enabled_only=False)
        if not bots or not channel_ids:
            return 0, 0
        success = 0
        total = 0
        for cid in channel_ids:
            cid_int = int(cid)
            for bot_doc in bots:
                if skip_already_promoted and cid_int in (bot_doc.get("admin_in") or []):
                    continue
                total += 1
                if await self.promote_bot_in_channel(bot_doc, cid_int):
                    success += 1
        return success, total

    async def revoke_bot_everywhere(self, bot_doc: dict[str, Any]) -> tuple[int, int]:
        """Revoke a bot's admin rights across all saved destinations (and admin_in list)."""
        channels = await self.db.list_channels()
        target_ids = sorted(
            {int(c["channel_id"]) for c in channels}
            | {int(cid) for cid in (bot_doc.get("admin_in") or [])}
        )
        ok_count = 0
        for cid in target_ids:
            if await self._promote_with_any_session(cid, bot_doc, REVOKE_PRIVILEGES):
                ok_count += 1
        return ok_count, len(target_ids)

    async def revoke_all_bots_in_channel(self, channel_id: int) -> int:
        """Revoke all worker bots' admin rights in a single disconnected destination."""
        bots = await self.db.list_bots(enabled_only=False)
        ok_count = 0
        for bot_doc in bots:
            if await self._promote_with_any_session(int(channel_id), bot_doc, REVOKE_PRIVILEGES):
                ok_count += 1
        return ok_count

    async def ensure_session_joined_channel(
        self,
        target_session: Client,
        channel_id: int,
    ) -> bool:
        """Ensure a backup user session is a member of channel_id (via invite link if private)."""
        try:
            await resolve_channel_safely(target_session, channel_id)
            return True
        except Exception:
            pass

        for admin_session in self.user_sessions.all_sessions():
            if admin_session is target_session:
                continue
            try:
                chat = await resolve_channel_safely(admin_session, channel_id)
                invite_link = getattr(chat, "invite_link", None)
                if not invite_link:
                    invite_link = await with_flood_wait(
                        lambda: admin_session.export_chat_invite_link(channel_id)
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
                continue
        return False
