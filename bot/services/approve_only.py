"""Approve-only join request enforcement across all saved destination channels."""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from pyrogram import Client, errors, raw

from bot.db import Database
from bot.services.clients import UserSessionPool, resolve_channel_safely
from bot.services.logger import LogService
from bot.utils.flood import format_rpc_error, with_flood_wait
from bot.utils.fonts import esc

log = logging.getLogger(__name__)


def _error_id(exc: BaseException) -> str:
    return str(getattr(exc, "ID", None) or exc.__class__.__name__).upper()


def _is_chat_not_modified(exc: BaseException) -> bool:
    if isinstance(exc, errors.ChatNotModified):
        return True
    err_id = _error_id(exc)
    return "CHAT_NOT_MODIFIED" in err_id or "CHAT_NOT_MODIFIED" in str(exc).upper()


def _is_chat_public_required(exc: BaseException) -> bool:
    if isinstance(exc, errors.ChatPublicRequired):
        return True
    err_id = _error_id(exc)
    return "CHAT_PUBLIC_REQUIRED" in err_id or "CHAT_PUBLIC_REQUIRED" in str(exc).upper()


def _is_invite_right_error(exc: BaseException) -> bool:
    if isinstance(exc, (errors.ChatAdminRequired, errors.ChatAdminInviteRequired)):
        return True
    err_id = _error_id(exc)
    return err_id in {"CHAT_ADMIN_REQUIRED", "CHAT_ADMIN_INVITE_REQUIRED", "RIGHT_FORBIDDEN"}


def _is_not_member_error(exc: BaseException) -> bool:
    if isinstance(exc, errors.ChannelPrivate):
        return True
    err_id = _error_id(exc)
    return err_id in {"CHANNEL_PRIVATE", "CHANNEL_INVALID", "PEER_ID_INVALID"}


def _to_input_channel(peer: Any) -> Any:
    """Convert InputPeerChannel (or compatible peer) into raw.types.InputChannel."""
    if isinstance(peer, raw.types.InputChannel):
        return peer
    if hasattr(peer, "channel_id") and hasattr(peer, "access_hash"):
        return raw.types.InputChannel(
            channel_id=int(peer.channel_id),
            access_hash=int(peer.access_hash),
        )
    return peer


def _to_input_user(user_obj: Any) -> Any:
    """Convert raw User / InputPeerUser into raw.types.InputUser."""
    if isinstance(user_obj, (raw.types.InputUser, raw.types.InputUserSelf)):
        return user_obj
    if hasattr(user_obj, "user_id") and hasattr(user_obj, "access_hash"):
        return raw.types.InputUser(
            user_id=int(user_obj.user_id),
            access_hash=int(user_obj.access_hash),
        )
    if hasattr(user_obj, "id") and hasattr(user_obj, "access_hash"):
        return raw.types.InputUser(
            user_id=int(user_obj.id),
            access_hash=int(user_obj.access_hash or 0),
        )
    return user_obj


@dataclass(slots=True)
class ApproveOnlyChannelFailure:
    """Failure details for a channel that could not enable approve-only mode."""

    channel_id: int
    channel_title: str
    reason: str


@dataclass(slots=True)
class ApproveOnlyLinkFailure:
    """Failure details for a specific invite link that could not be converted."""

    channel_id: int
    channel_title: str
    link: str
    reason: str


@dataclass(slots=True)
class ApproveOnlyResult:
    """Aggregate report returned after processing all saved destination channels."""

    done_channels: int = 0
    total_channels: int = 0
    links_updated: int = 0
    limits_removed: int = 0
    channel_failures: list[ApproveOnlyChannelFailure] = field(default_factory=list)
    link_failures: list[ApproveOnlyLinkFailure] = field(default_factory=list)

    def format_summary_html(self, *, include_note: bool = True) -> str:
        """Build HTML summary (rendered via small_caps by ui sender / logger)."""
        lines = [
            f"<code>{self.done_channels}</code> of <code>{self.total_channels}</code> channels done. "
            f"Links updated: <code>{self.links_updated}</code>. "
            f"Usage limits removed: <code>{self.limits_removed}</code>."
        ]
        if self.channel_failures:
            lines.append("\n<b>Failed Channels:</b>")
            for cf in self.channel_failures[:25]:
                lines.append(
                    f"• <b>{esc(cf.channel_title)}</b> (<code>{cf.channel_id}</code>): {esc(cf.reason)}"
                )
            if len(self.channel_failures) > 25:
                lines.append(f"... and {len(self.channel_failures) - 25} more channel failure(s).")

        if self.link_failures:
            lines.append("\n<b>Failed Links:</b>")
            for lf in self.link_failures[:25]:
                lines.append(
                    f"• <b>{esc(lf.channel_title)}</b> (<code>{lf.channel_id}</code>) "
                    f"{esc(lf.link)}: {esc(lf.reason)}"
                )
            if len(self.link_failures) > 25:
                lines.append(f"... and {len(self.link_failures) - 25} more link failure(s).")

        if include_note:
            lines.append(
                "\nNote: Links created later by admins do not require approval unless they "
                "enable it themselves, so run /approveonly again after creating new links."
            )
        return "\n".join(lines)


class ApproveOnlyService:
    """Turns on 'Approve new members' across saved destination channels using the OWNER session ONLY."""

    def __init__(
        self,
        db: Database,
        user_sessions: UserSessionPool,
        logger_service: LogService | None = None,
        *,
        min_api_delay_seconds: float = 2.0,
    ) -> None:
        self.db = db
        self.user_sessions = user_sessions
        self.logger_service = logger_service
        self.min_api_delay_seconds = max(0.0, float(min_api_delay_seconds))
        self._last_api_ts: float | None = None
        self._toggle_params = set(inspect.signature(raw.functions.channels.ToggleJoinRequest).parameters)

    async def _pace(self) -> None:
        """Enforce minimum delay between raw Telegram API calls."""
        if self.min_api_delay_seconds <= 0.0:
            return
        if self._last_api_ts is not None:
            rem = self.min_api_delay_seconds - (time.monotonic() - self._last_api_ts)
            if rem > 0:
                await asyncio.sleep(rem)
        self._last_api_ts = time.monotonic()

    async def _invoke_owner(
        self,
        owner_client: Client,
        request: Any,
        *,
        method_name: str,
        chat_id: int,
        owner_name: str,
    ) -> Any:
        await self._pace()
        return await with_flood_wait(
            lambda: owner_client.invoke(request),
            method=method_name,
            chat_id=chat_id,
            bot_name=owner_name,
        )

    async def _resolve_channel_peer(
        self,
        owner_client: Client,
        channel_id: int,
        *,
        owner_name: str,
    ) -> Any:
        try:
            await self._pace()
            return await with_flood_wait(
                lambda: owner_client.resolve_peer(channel_id),
                method="resolve_peer",
                chat_id=channel_id,
                bot_name=owner_name,
            )
        except (errors.PeerIdInvalid, errors.ChannelInvalid):
            await resolve_channel_safely(owner_client, channel_id)
            await self._pace()
            return await with_flood_wait(
                lambda: owner_client.resolve_peer(channel_id),
                method="resolve_peer",
                chat_id=channel_id,
                bot_name=owner_name,
            )

    async def resolve_saved_destinations(self, owner_client: Client) -> list[dict[str, Any]]:
        """Resolve all saved destination channels (name + id) via the owner session only."""
        saved = await self.db.list_channels()
        resolved: list[dict[str, Any]] = []
        for ch in saved:
            cid = int(ch["channel_id"])
            title = str(ch.get("title") or cid)
            try:
                chat = await resolve_channel_safely(owner_client, cid)
                if chat is not None and getattr(chat, "title", None):
                    title = str(chat.title)
            except Exception as exc:
                log.debug("Could not refresh channel title for %s via owner session: %s", cid, format_rpc_error(exc))
            resolved.append({"channel_id": cid, "title": title, "approve_only": bool(ch.get("approve_only"))})
        return resolved

    async def _fetch_active_invites(
        self,
        owner_client: Client,
        peer: Any,
        channel_id: int,
        owner_id: int,
        owner_name: str,
    ) -> list[Any]:
        """Enumerate ALL active (non-revoked, non-expired) invite links across every admin."""
        admins_res = await self._invoke_owner(
            owner_client,
            raw.functions.messages.GetAdminsWithInvites(peer=peer),
            method_name="messages.GetAdminsWithInvites",
            chat_id=channel_id,
            owner_name=owner_name,
        )

        users_by_id: dict[int, Any] = {}
        for u in getattr(admins_res, "users", None) or []:
            if getattr(u, "id", None) is not None:
                users_by_id[int(u.id)] = u

        admin_entries = list(getattr(admins_res, "admins", None) or [])
        admin_refs: list[tuple[int, Any]] = []
        seen_admin_ids: set[int] = set()

        for adm in admin_entries:
            aid = int(adm.admin_id)
            if aid in seen_admin_ids:
                continue
            seen_admin_ids.add(aid)
            if aid in users_by_id:
                admin_refs.append((aid, _to_input_user(users_by_id[aid])))
            elif aid == owner_id:
                admin_refs.append((aid, raw.types.InputUserSelf()))
            else:
                try:
                    await self._pace()
                    resolved_u = await with_flood_wait(
                        lambda target=aid: owner_client.resolve_peer(target),
                        method="resolve_peer",
                        chat_id=channel_id,
                        bot_name=owner_name,
                    )
                    admin_refs.append((aid, _to_input_user(resolved_u)))
                except Exception:
                    continue

        if owner_id not in seen_admin_ids:
            admin_refs.append((owner_id, raw.types.InputUserSelf()))

        now_ts = int(time.time())
        active_by_link: dict[str, Any] = {}
        page_limit = 100

        for _aid, input_admin in admin_refs:
            offset_date: int | None = None
            offset_link: str | None = None
            while True:
                batch = await self._invoke_owner(
                    owner_client,
                    raw.functions.messages.GetExportedChatInvites(
                        peer=peer,
                        admin_id=input_admin,
                        limit=page_limit,
                        revoked=False,
                        offset_date=offset_date,
                        offset_link=offset_link,
                    ),
                    method_name="messages.GetExportedChatInvites",
                    chat_id=channel_id,
                    owner_name=owner_name,
                )
                invites = list(getattr(batch, "invites", None) or [])
                if not invites:
                    break

                new_in_page = 0
                for inv in invites:
                    link = str(getattr(inv, "link", "") or "")
                    if not link:
                        continue
                    if link not in active_by_link:
                        new_in_page += 1
                    revoked = bool(getattr(inv, "revoked", False))
                    expire_date = getattr(inv, "expire_date", None)
                    expired = expire_date is not None and int(expire_date) > 0 and int(expire_date) <= now_ts
                    if not revoked and not expired:
                        active_by_link[link] = inv

                if len(invites) < page_limit or new_in_page == 0:
                    break
                last_inv = invites[-1]
                offset_date = int(getattr(last_inv, "date", 0) or 0)
                offset_link = str(getattr(last_inv, "link", "") or "")

        return list(active_by_link.values())

    async def enable_approve_only_all(
        self,
        *,
        apply_to_invites: bool = True,
        on_progress: Callable[[int, int, str], Awaitable[None]] | None = None,
    ) -> ApproveOnlyResult:
        """Enable approve-only join requests for ALL saved destination channels sequentially."""
        owner_client = self.user_sessions.get_owner_session()
        if owner_client is None:
            raise RuntimeError("Run Setup first")

        me = await with_flood_wait(owner_client.get_me, method="get_me", bot_name="OwnerSession")
        owner_id = int(me.id)
        owner_name = getattr(me, "first_name", None) or f"Owner {owner_id}"

        channels = await self.db.list_channels()
        result = ApproveOnlyResult(total_channels=len(channels))
        if not channels:
            return result

        supports_apply_flag = "apply_to_invites" in self._toggle_params

        for idx, ch in enumerate(channels, start=1):
            cid = int(ch["channel_id"])
            title = str(ch.get("title") or cid)
            channel_failed_reason: str | None = None
            channel_link_failures: list[ApproveOnlyLinkFailure] = []
            need_link_pass = bool(apply_to_invites) or not supports_apply_flag
            public_toggle_ok = False

            try:
                peer = await self._resolve_channel_peer(owner_client, cid, owner_name=owner_name)

                # Step 3a: Channel-level channels.ToggleJoinRequest
                toggle_kwargs: dict[str, Any] = {
                    "channel": _to_input_channel(peer),
                    "enabled": True,
                }
                if supports_apply_flag:
                    toggle_kwargs["apply_to_invites"] = bool(apply_to_invites)

                try:
                    await self._invoke_owner(
                        owner_client,
                        raw.functions.channels.ToggleJoinRequest(**toggle_kwargs),
                        method_name="channels.ToggleJoinRequest",
                        chat_id=cid,
                        owner_name=owner_name,
                    )
                    public_toggle_ok = True
                except Exception as exc:
                    if _is_chat_not_modified(exc):
                        public_toggle_ok = True
                    elif _is_chat_public_required(exc):
                        # Private channel: per-invite link updates enforce join approval
                        need_link_pass = True
                        public_toggle_ok = True
                    elif _is_invite_right_error(exc):
                        channel_failed_reason = "owner session is not admin with the invite-users right"
                    elif _is_not_member_error(exc):
                        channel_failed_reason = "owner session is not a member of this channel"
                    else:
                        channel_failed_reason = format_rpc_error(exc)

                # Step 3b: Per-invite link updates (private channel, unsupported flag, or toggle ON)
                if channel_failed_reason is None and need_link_pass:
                    try:
                        active_invites = await self._fetch_active_invites(
                            owner_client,
                            peer,
                            cid,
                            owner_id,
                            owner_name,
                        )
                    except Exception as exc:
                        if _is_invite_right_error(exc):
                            channel_failed_reason = "owner session is not admin with the invite-users right"
                        elif _is_not_member_error(exc):
                            channel_failed_reason = "owner session is not a member of this channel"
                        else:
                            channel_failed_reason = format_rpc_error(exc)
                        active_invites = []

                    failed_links_set: set[str] = set()
                    if channel_failed_reason is None:
                        for inv in active_invites:
                            link = str(getattr(inv, "link", "") or "")
                            if getattr(inv, "subscription_pricing", None) is not None:
                                channel_link_failures.append(
                                    ApproveOnlyLinkFailure(cid, title, link, "paid-subscription link")
                                )
                                failed_links_set.add(link)
                                continue

                            usage_limit = getattr(inv, "usage_limit", None)
                            has_limit = usage_limit is not None and int(usage_limit) > 0
                            req_needed = bool(getattr(inv, "request_needed", False))
                            if req_needed and not has_limit:
                                continue

                            edit_kwargs: dict[str, Any] = {
                                "peer": peer,
                                "link": link,
                                "request_needed": True,
                            }
                            if has_limit:
                                edit_kwargs["usage_limit"] = 0

                            try:
                                await self._invoke_owner(
                                    owner_client,
                                    raw.functions.messages.EditExportedChatInvite(**edit_kwargs),
                                    method_name="messages.EditExportedChatInvite",
                                    chat_id=cid,
                                    owner_name=owner_name,
                                )
                                result.links_updated += 1
                                if has_limit:
                                    result.limits_removed += 1
                            except Exception as exc:
                                if _is_chat_not_modified(exc):
                                    continue
                                err_upper = _error_id(exc)
                                inv_admin_id = getattr(inv, "admin_id", None)
                                if "STARS" in err_upper or "SUBSCRIPTION" in err_upper:
                                    reason = "paid-subscription link"
                                elif inv_admin_id is not None and int(inv_admin_id) != owner_id and _is_invite_right_error(exc):
                                    reason = "link belongs to another admin"
                                elif _is_invite_right_error(exc):
                                    reason = "owner session is not admin with the invite-users right"
                                else:
                                    reason = format_rpc_error(exc)
                                channel_link_failures.append(
                                    ApproveOnlyLinkFailure(cid, title, link, reason)
                                )
                                failed_links_set.add(link)

                        # Step 3c: Verify active invite links now have request_needed=True
                        try:
                            verified_invites = await self._fetch_active_invites(
                                owner_client,
                                peer,
                                cid,
                                owner_id,
                                owner_name,
                            )
                            for vinv in verified_invites:
                                vlink = str(getattr(vinv, "link", "") or "")
                                if vlink in failed_links_set:
                                    continue
                                if not bool(getattr(vinv, "request_needed", False)):
                                    v_admin = getattr(vinv, "admin_id", None)
                                    if getattr(vinv, "subscription_pricing", None) is not None:
                                        v_reason = "paid-subscription link"
                                    elif v_admin is not None and int(v_admin) != owner_id:
                                        v_reason = "link belongs to another admin"
                                    else:
                                        v_reason = "verification failed: request_needed is still OFF"
                                    channel_link_failures.append(
                                        ApproveOnlyLinkFailure(cid, title, vlink, v_reason)
                                    )
                                    failed_links_set.add(vlink)
                        except Exception as exc:
                            channel_failed_reason = f"Verification failed: {format_rpc_error(exc)}"

            except Exception as exc:
                if _is_invite_right_error(exc):
                    channel_failed_reason = "owner session is not admin with the invite-users right"
                elif _is_not_member_error(exc):
                    channel_failed_reason = "owner session is not a member of this channel"
                else:
                    channel_failed_reason = format_rpc_error(exc)

            if channel_failed_reason is not None:
                result.channel_failures.append(
                    ApproveOnlyChannelFailure(cid, title, channel_failed_reason)
                )
            elif channel_link_failures:
                result.link_failures.extend(channel_link_failures)
            elif public_toggle_ok:
                result.done_channels += 1
                await self.db.mark_channel_approve_only(cid, True)

            if on_progress is not None:
                try:
                    await on_progress(idx, result.total_channels, title)
                except Exception:
                    pass

        if self.logger_service is not None:
            summary_for_log = result.format_summary_html(include_note=False)
            await self.logger_service.log_audit(f"<b>Approve-Only Summary</b>\n{summary_for_log}")

        return result
