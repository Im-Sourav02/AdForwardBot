"""Cursor-based backup clone sync state machine (Change 3) and single-clone Channel Mode helpers (Change 4)."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from pyrogram import Client, errors, raw

from bot.config import Config
from bot.db import Database
from bot.services.approve_only import (
    _is_chat_not_modified,
    _is_chat_public_required,
    _is_invite_right_error,
    _is_not_member_error,
    _to_input_channel,
    _to_input_user,
)
from bot.services.clients import UserSessionPool, resolve_channel_safely
from bot.services.promoter import PromoterService, WORKER_PRIVILEGES
from bot.utils.flood import format_rpc_error, with_flood_wait

log = logging.getLogger(__name__)


class CloneSyncService:
    """Manages clone_links state machine: creating -> promoting -> catching_up -> live."""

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
        self._running = False
        self._wake_event = asyncio.Event()
        self._sync_task: asyncio.Task[None] | None = None
        self._head_task: asyncio.Task[None] | None = None
        self._on_work_queued_cb: Any = None

    def attach_scheduler_wake(self, cb: Any) -> None:
        """Register callback invoked whenever new clone_lane chunks are enqueued."""
        self._on_work_queued_cb = cb

    def wake(self) -> None:
        self._wake_event.set()
        if self._on_work_queued_cb is not None:
            try:
                self._on_work_queued_cb()
            except Exception:
                pass

    async def start(self) -> None:
        """Start background catch-up queue generator and 60s owner head_main_id refresher."""
        self._running = True
        self._wake_event.set()
        self._sync_task = asyncio.create_task(self._sync_loop(), name="clone_sync_loop")
        self._head_task = asyncio.create_task(self._head_refresh_loop(), name="clone_head_refresh")

    async def stop(self) -> None:
        """Stop background clone sync loops cleanly."""
        self._running = False
        self._wake_event.set()
        for t in (self._sync_task, self._head_task):
            if t is not None and not t.done():
                t.cancel()
                try:
                    await t
                except asyncio.CancelledError:
                    pass
        self._sync_task = None
        self._head_task = None

    async def fetch_latest_main_id(self, main_channel_id: int) -> int:
        """Query owner session (ONLY) for latest message ID in main_channel_id."""
        mid_best = 0
        # Also consider any existing stored head_main_id so transient failures never regress head
        existing = await self.db._retry(
            "find_existing_clone_head",
            lambda: self.db.clone_links.find({"main_channel_id": int(main_channel_id)}, {"head_main_id": 1}).to_list(
                length=None
            ),
        )
        for d in existing:
            mid_best = max(mid_best, int(d.get("head_main_id") or 0))

        owner = self.user_sessions.get_owner_session()
        if owner is None:
            return mid_best

        try:
            try:
                await resolve_channel_safely(owner, int(main_channel_id))
            except Exception:
                pass
            if hasattr(owner, "get_chat_history"):
                async for msg in owner.get_chat_history(int(main_channel_id), limit=1):
                    if msg is not None and getattr(msg, "id", None) is not None:
                        mid_best = max(mid_best, int(msg.id))
                        break
        except Exception as exc:
            log.debug("Owner head_main_id check failed for %s: %s", main_channel_id, format_rpc_error(exc))
        return mid_best

    async def on_clone_created_and_promoted(
        self,
        *,
        account_id: int,
        main_channel_id: int,
        main_title: str,
        clone_channel_id: int,
        clone_title: str,
        origin: str = "created",
        skip_level: bool = False,
        clone_job: str | None = None,
    ) -> dict[str, Any]:
        """Transition promoted clone to catching_up (if head > 0 and not skip_level) or live."""
        head = await self.fetch_latest_main_id(int(main_channel_id))
        if skip_level or head <= 0:
            state = "live"
            cursor_val = head if skip_level else 0
        else:
            state = "catching_up"
            cursor_val = 0

        link_doc = await self.db.upsert_clone_link(
            account_id=int(account_id),
            main_channel_id=int(main_channel_id),
            main_title=main_title,
            clone_channel_id=int(clone_channel_id),
            clone_title=clone_title,
            state=state,
            cursor_main_id=cursor_val,
            head_main_id=head,
            origin=origin,
            clone_job=clone_job,
        )
        if state == "catching_up" and head > 0:
            settings = await self.db.get_settings()
            await self.db.enqueue_clone_lane_chunks(
                clone_channel_id=int(clone_channel_id),
                main_channel_id=int(main_channel_id),
                account_id=int(account_id),
                main_title=main_title,
                start_id=1,
                end_id=head,
                chunk_size=self.config.effective_worker_chunk_size,
                auto_pin=bool(settings.get("auto_pin", False)),
            )
        await self._refresh_account_mirror_task(int(account_id))
        self.wake()
        return link_doc

    async def ensure_clone_work_queued(self) -> int:
        """Generate pending ordered lane_chunks for catching_up / live clones where cursor < head."""
        links = await self.db.list_clone_links(states=["catching_up", "live"])
        if not links:
            return 0
        accounts = {int(a["user_id"]): a for a in await self.db.list_accounts()}
        settings = await self.db.get_settings()
        auto_pin = bool(settings.get("auto_pin", False))
        chunk_sz = self.config.effective_worker_chunk_size
        total_added = 0

        for lnk in links:
            aid = int(lnk["account_id"])
            acc = accounts.get(aid)
            if acc is not None and acc.get("paused"):
                continue
            cursor_id = int(lnk.get("cursor_main_id") or 0)
            head_id = int(lnk.get("head_main_id") or 0)
            if cursor_id < head_id:
                added = await self.db.enqueue_clone_lane_chunks(
                    clone_channel_id=int(lnk["clone_channel_id"]),
                    main_channel_id=int(lnk["main_channel_id"]),
                    account_id=aid,
                    main_title=str(lnk.get("main_title") or lnk["main_channel_id"]),
                    start_id=cursor_id + 1,
                    end_id=head_id,
                    chunk_size=chunk_sz,
                    auto_pin=auto_pin,
                )
                total_added += added
                if lnk.get("state") == "live":
                    await self.db.update_clone_link(int(lnk["clone_channel_id"]), state="catching_up")
        if total_added > 0:
            self.wake()
        return total_added

    async def sync_all_once(self) -> int:
        """Run one full clone sync queue generation pass across active clones."""
        return await self.ensure_clone_work_queued()

    async def on_clone_chunk_done(
        self,
        clone_channel_id: int,
        chunk_to_id: int,
        copied_delta: int = 0,
    ) -> dict[str, Any] | None:
        """Advance clone cursor on confirmed chunk completion and mark live when cursor >= head."""
        lnk = await self.db.advance_clone_cursor(clone_channel_id, chunk_to_id, copied_delta=copied_delta)
        if lnk is not None:
            await self._refresh_account_mirror_task(int(lnk["account_id"]), clone_title=str(lnk.get("clone_title") or ""))
        return lnk

    async def refresh_all_heads(self) -> int:
        """Refresh head_main_id from owner session every 60s so manual main-channel posts sync too."""
        links = await self.db.list_clone_links(states=["creating", "promoting", "catching_up", "live", "paused"])
        main_ids = sorted({int(l["main_channel_id"]) for l in links if l.get("main_channel_id")})
        bumped = 0
        for mid in main_ids:
            latest = await self.fetch_latest_main_id(mid)
            if latest > 0:
                bumped += await self.db.bump_clone_head(mid, latest)
        await self.ensure_clone_work_queued()
        return bumped

    async def pause_account_clones(self, account_id: int) -> None:
        """Pause catching_up/live clone_links for account_id and drop pending clone lane_chunks."""
        links = await self.db.list_clone_links(account_id=int(account_id), states=["catching_up", "live"])
        for lnk in links:
            cid = int(lnk["clone_channel_id"])
            await self.db.update_clone_link(cid, state="paused", prev_state=lnk.get("state"))
            await self.db.cancel_clone_lane_chunks(cid)
        await self._refresh_account_mirror_task(int(account_id))

    async def resume_account_clones(self, account_id: int) -> None:
        """Restore paused clone_links for account_id into catching_up or live and trigger workers."""
        links = await self.db.list_clone_links(account_id=int(account_id), states=["paused"])
        for lnk in links:
            cid = int(lnk["clone_channel_id"])
            cursor_id = int(lnk.get("cursor_main_id") or 0)
            head_id = int(lnk.get("head_main_id") or 0)
            new_st = "catching_up" if cursor_id < head_id else "live"
            await self.db.update_clone_link(cid, state=new_st, error_reason=None)
        await self.ensure_clone_work_queued()
        await self._refresh_account_mirror_task(int(account_id))
        self.wake()

    async def unlink_clone(self, clone_channel_id: int) -> dict[str, Any] | None:
        """Stop syncing pair (state='unlinked') and drop clone mapping while keeping TG channels."""
        cid = int(clone_channel_id)
        lnk = await self.db.get_clone_link(cid)
        if lnk is None:
            return None
        await self.db.cancel_clone_lane_chunks(cid)
        if lnk.get("main_channel_id"):
            await self.db._retry(
                "unset_one_clone_mapping",
                lambda: self.db.channels.update_one(
                    {"channel_id": int(lnk["main_channel_id"])},
                    {"$unset": {f"clones.{int(lnk['account_id'])}": ""}},
                ),
            )
        return await self.db.update_clone_link(cid, state="unlinked", error_reason=None)

    async def relink_clone(
        self,
        clone_channel_id: int,
        main_channel_id: int,
        *,
        level_up: bool,
    ) -> tuple[bool, str]:
        """Relink an unlinked clone to main_channel_id via Level it up OR Skip Leveling."""
        cid = int(clone_channel_id)
        mid = int(main_channel_id)
        lnk = await self.db.get_clone_link(cid)
        if lnk is None:
            return False, "Clone not found."
        main_ch = await self.db.get_channel(mid)
        if main_ch is None:
            return False, "Destination channel not found."

        aid = int(lnk["account_id"])
        main_title = str(main_ch.get("title") or mid)
        head = await self.fetch_latest_main_id(mid)

        # Promote workers in clone using ONLY this backup account's own session
        backup_sess = self.user_sessions.get_session(aid)
        if backup_sess is not None:
            for bot_doc in await self.db.list_bots(enabled_only=True):
                ok_p, reason_p = await self.promoter.promote_bot_with_session(
                    backup_sess,
                    bot_doc,
                    cid,
                    privileges=WORKER_PRIVILEGES,
                    record_dest=False,
                    session_role="backup",
                )
                if not ok_p:
                    err_txt = reason_p or "Backup account is not admin of the clone channel"
                    await self.db.update_clone_link(
                        cid,
                        main_channel_id=mid,
                        main_title=main_title,
                        state="error",
                        error_reason=err_txt,
                    )
                    return False, err_txt

        await self.db.set_channel_clone(mid, aid, cid)
        await self.db.cancel_clone_lane_chunks(cid)
        keep_origin = str(lnk.get("origin") or "created")

        if level_up:
            await self.db._retry(
                "clear_relink_sent_log",
                lambda: self.db.sent_log.delete_many({"job_id": f"cl_{abs(cid)}", "dest_id": cid}),
            )
            cursor_val = 0
            new_state = "catching_up" if head > 0 else "live"
            await self.db.update_clone_link(
                cid,
                main_channel_id=mid,
                main_title=main_title,
                state=new_state,
                origin=keep_origin,
                cursor_main_id=cursor_val,
                head_main_id=head,
                total=head,
                error_reason=None,
            )
            if head > 0:
                settings = await self.db.get_settings()
                await self.db.enqueue_clone_lane_chunks(
                    clone_channel_id=cid,
                    main_channel_id=mid,
                    account_id=aid,
                    main_title=main_title,
                    start_id=1,
                    end_id=head,
                    chunk_size=self.config.effective_worker_chunk_size,
                    auto_pin=bool(settings.get("auto_pin", False)),
                )
                self.wake()
            return True, f"Relinked & leveling up {head} message(s)."

        # [Skip Leveling]: set cursor = head so ONLY real-time future messages flow
        await self.db.update_clone_link(
            cid,
            main_channel_id=mid,
            main_title=main_title,
            state="live",
            cursor_main_id=head,
            head_main_id=head,
            total=head,
            error_reason=None,
        )
        return True, "Relinked (skipped leveling — live messages only)."

    async def remove_clone(self, clone_channel_id: int) -> None:
        """Stop syncing, remove clone_links & channels.clones mapping, keeping Telegram channel."""
        cid = int(clone_channel_id)
        lnk = await self.db.get_clone_link(cid)
        await self.db.cancel_clone_lane_chunks(cid)
        if lnk is not None and lnk.get("main_channel_id"):
            await self.db._retry(
                "unset_one_clone_remove",
                lambda: self.db.channels.update_one(
                    {"channel_id": int(lnk["main_channel_id"])},
                    {"$unset": {f"clones.{int(lnk['account_id'])}": "", f"mirror_blocked.{int(lnk['account_id'])}": ""}},
                ),
            )
        await self.db.delete_clone_link(cid)

    async def set_clone_approve_only(self, clone_channel_id: int, enable: bool) -> tuple[bool, str]:
        """Enable or disable 'Approve new members' on a single clone using ONLY its backup session."""
        cid = int(clone_channel_id)
        lnk = await self.db.get_clone_link(cid)
        if lnk is None:
            return False, "Clone not found."

        aid = int(lnk["account_id"])
        backup_client = self.user_sessions.get_session(aid)
        if backup_client is None:
            return False, "Backup account session is offline or invalid."

        try:
            me = await with_flood_wait(backup_client.get_me, method="get_me", bot_name=f"Backup {aid}")
            b_uid = int(me.id)
            b_name = getattr(me, "first_name", None) or f"Backup {aid}"
        except Exception as exc:
            return False, f"Backup session unavailable: {format_rpc_error(exc)}"

        try:
            try:
                peer = await with_flood_wait(
                    lambda: backup_client.resolve_peer(cid),
                    method="resolve_peer",
                    chat_id=cid,
                    bot_name=b_name,
                )
            except (errors.PeerIdInvalid, errors.ChannelInvalid):
                await resolve_channel_safely(backup_client, cid)
                peer = await with_flood_wait(
                    lambda: backup_client.resolve_peer(cid),
                    method="resolve_peer",
                    chat_id=cid,
                    bot_name=b_name,
                )
        except Exception as exc:
            return False, f"Backup account cannot access clone channel: {format_rpc_error(exc)}"

        # Step 1: Channel-level channels.ToggleJoinRequest
        need_link_pass = True
        try:
            await with_flood_wait(
                lambda: backup_client.invoke(
                    raw.functions.channels.ToggleJoinRequest(
                        channel=_to_input_channel(peer),
                        enabled=bool(enable),
                        apply_to_invites=bool(enable),
                    )
                ),
                method="channels.ToggleJoinRequest",
                chat_id=cid,
                bot_name=b_name,
            )
        except Exception as exc:
            if _is_chat_not_modified(exc):
                pass
            elif _is_chat_public_required(exc):
                need_link_pass = True
            elif _is_invite_right_error(exc):
                return False, "Backup account is not admin with invite-users right in clone channel."
            elif _is_not_member_error(exc):
                return False, "Backup account is not a member of the clone channel."
            else:
                return False, format_rpc_error(exc)

        updated_links = 0
        limits_cleared = 0
        link_failures: list[str] = []

        if need_link_pass:
            try:
                admins_res = await with_flood_wait(
                    lambda: backup_client.invoke(raw.functions.messages.GetAdminsWithInvites(peer=peer)),
                    method="messages.GetAdminsWithInvites",
                    chat_id=cid,
                    bot_name=b_name,
                )
            except Exception as exc:
                return False, f"Could not inspect clone invites: {format_rpc_error(exc)}"

            users_by_id = {
                int(u.id): u for u in (getattr(admins_res, "users", None) or []) if getattr(u, "id", None) is not None
            }
            admin_refs: list[tuple[int, Any]] = []
            seen_a: set[int] = set()
            for adm in getattr(admins_res, "admins", None) or []:
                adm_id = int(adm.admin_id)
                if adm_id in seen_a:
                    continue
                seen_a.add(adm_id)
                if adm_id in users_by_id:
                    admin_refs.append((adm_id, _to_input_user(users_by_id[adm_id])))
                elif adm_id == b_uid:
                    admin_refs.append((adm_id, raw.types.InputUserSelf()))
            if b_uid not in seen_a:
                admin_refs.append((b_uid, raw.types.InputUserSelf()))

            active_by_link: dict[str, Any] = {}
            for _adm_id, input_adm in admin_refs:
                offset_date = None
                offset_link = None
                while True:
                    batch = await with_flood_wait(
                        lambda ia=input_adm, od=offset_date, ol=offset_link: backup_client.invoke(
                            raw.functions.messages.GetExportedChatInvites(
                                peer=peer,
                                admin_id=ia,
                                limit=100,
                                revoked=False,
                                offset_date=od,
                                offset_link=ol,
                            )
                        ),
                        method="messages.GetExportedChatInvites",
                        chat_id=cid,
                        bot_name=b_name,
                    )
                    invites = list(getattr(batch, "invites", None) or [])
                    if not invites:
                        break
                    new_cnt = 0
                    for inv in invites:
                        link = str(getattr(inv, "link", "") or "")
                        if link and link not in active_by_link and not getattr(inv, "revoked", False):
                            active_by_link[link] = inv
                            new_cnt += 1
                    if len(invites) < 100 or new_cnt == 0:
                        break
                    last_inv = invites[-1]
                    offset_date = int(getattr(last_inv, "date", 0) or 0)
                    offset_link = str(getattr(last_inv, "link", "") or "")

            for link, inv in active_by_link.items():
                if getattr(inv, "subscription_pricing", None) is not None:
                    link_failures.append(f"{link}: paid-subscription link")
                    continue
                usage_limit = getattr(inv, "usage_limit", None)
                has_limit = usage_limit is not None and int(usage_limit) > 0
                cur_req = bool(getattr(inv, "request_needed", False))
                if cur_req == bool(enable) and (not enable or not has_limit):
                    continue
                edit_kw: dict[str, Any] = {
                    "peer": peer,
                    "link": link,
                    "request_needed": bool(enable),
                }
                if enable and has_limit:
                    edit_kw["usage_limit"] = 0
                try:
                    await with_flood_wait(
                        lambda kw=edit_kw: backup_client.invoke(raw.functions.messages.EditExportedChatInvite(**kw)),
                        method="messages.EditExportedChatInvite",
                        chat_id=cid,
                        bot_name=b_name,
                    )
                    updated_links += 1
                    if enable and has_limit:
                        limits_cleared += 1
                except Exception as exc:
                    if not _is_chat_not_modified(exc):
                        link_failures.append(f"{link}: {format_rpc_error(exc)}")

        await self.db.update_clone_link(cid, approve_only=bool(enable and not link_failures))
        state_word = "ON" if enable else "OFF"
        summary = f"Approve new members: {state_word}. Links updated: {updated_links}, usage limits cleared: {limits_cleared}."
        if link_failures:
            summary += f" Failed links: {'; '.join(link_failures[:5])}"
            return False, summary
        return True, summary

    async def _refresh_account_mirror_task(self, account_id: int, *, clone_title: str = "") -> None:
        links = await self.db.list_clone_links(account_id=int(account_id))
        acc = await self.db.get_account(int(account_id))
        is_paused = bool(acc and acc.get("paused"))
        done_sum = sum(int(l.get("cursor_main_id") or 0) for l in links if l.get("state") != "unlinked")
        head_sum = sum(int(l.get("head_main_id") or 0) for l in links if l.get("state") != "unlinked")
        catching = [l for l in links if l.get("state") in ("catching_up",) and int(l.get("cursor_main_id") or 0) < int(l.get("head_main_id") or 0)]
        err_link = next((l for l in links if l.get("state") == "error"), None)

        if is_paused:
            st = "paused"
            now_text = "Paused"
        elif catching:
            c0 = catching[0]
            ch_t = clone_title or str(c0.get("clone_title") or c0["clone_channel_id"])
            st = "running"
            now_text = f"Catching up {ch_t}: {c0.get('cursor_main_id', 0)}/{c0.get('head_main_id', 0)}"
        elif err_link is not None:
            st = "error"
            now_text = str(err_link.get("error_reason") or "Clone sync error")
        else:
            st = "idle"
            now_text = "Idle: all caught up"

        await self.db.upsert_account_task(
            int(account_id),
            "mirror",
            state=st,
            done=done_sum,
            total=head_sum,
            current_channel=clone_title,
            now_text=now_text,
            error_text=err_link.get("error_reason") if err_link else None,
        )

    async def _sync_loop(self) -> None:
        while self._running:
            try:
                await self.ensure_clone_work_queued()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                log.warning("Clone sync loop iteration failed: %s", exc)
            self._wake_event.clear()
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                pass

    async def _head_refresh_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(60.0)
                if not self._running:
                    return
                await self.refresh_all_heads()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                log.warning("Clone head refresh loop iteration failed: %s", exc)
