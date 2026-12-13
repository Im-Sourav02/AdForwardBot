"""Admin management handlers (Settings > Admins): list, detail, add with timeout, delete."""

from __future__ import annotations

import asyncio
import time
from typing import Any
from uuid import uuid4

from pyrogram import Client, enums, errors, filters
from pyrogram.types import CallbackQuery, LinkPreviewOptions, Message

from bot.app import AppContext
from bot.handlers.common import can_manage_admins, require_admin_callback
from bot.state import UserFlowState
from bot.ui.menus import (
    admin_add_prompt_menu,
    admin_delete_confirm_menu,
    admin_detail_menu,
    admins_menu,
)
from bot.ui.sender import answer_ui, edit_ui, reply_ui, send_ui
from bot.utils.flood import with_flood_wait
from bot.utils.fonts import esc, small_caps


def _format_user_name(user: Any) -> str:
    """Extract display name from a Kurigram User or fall back to Unknown."""
    full = " ".join(
        p for p in [getattr(user, "first_name", None), getattr(user, "last_name", None)] if p
    ).strip()
    if full:
        return full
    uname = getattr(user, "username", None)
    if uname:
        return f"@{uname}"
    return "Unknown"


async def _actor_label(ctx: AppContext, actor_id: int) -> str:
    """Build actor display string for audit logs."""
    actor = await ctx.db.get_admin(actor_id)
    name = (actor.get("name") or "").strip() if actor else ""
    if name and name not in ("Unknown", "Owner"):
        return f"{name} ({actor_id})"
    if name == "Owner":
        return f"Owner ({actor_id})"
    return str(actor_id)


async def _render_admins_list(
    ctx: AppContext,
    viewer_id: int,
    page: int = 0,
) -> tuple[str, Any]:
    admins, clamped, total_pages, total_count = await ctx.db.list_admins_page(page, page_size=8)
    can_manage = await can_manage_admins(ctx, viewer_id)
    return admins_menu(
        admins=admins,
        page=clamped,
        total_pages=total_pages,
        total_count=total_count,
        owner_id=ctx.config.owner_id,
        can_manage=can_manage,
    )


async def _resolve_user_name(ctx: AppContext, target_id: int) -> str:
    """Resolve user display name via get_users, returning 'Unknown' on PEER_ID_INVALID/error."""
    try:
        user = await with_flood_wait(lambda: ctx.manager.get_users(target_id))
        if user is None:
            return "Unknown"
        return _format_user_name(user)
    except (
        errors.PeerIdInvalid,
        errors.UserIdInvalid,
        errors.UsernameInvalid,
        errors.BadRequest,
        errors.RPCError,
    ):
        return "Unknown"
    except Exception:
        return "Unknown"


async def _add_admin_timeout_watcher(
    ctx: AppContext,
    uid: int,
    nonce: str,
    prompt_chat_id: int,
    prompt_msg_id: int,
    timeout_seconds: float,
) -> None:
    """Expire the Add Admin prompt after 60s and return to the Admins list."""
    try:
        await asyncio.sleep(timeout_seconds)
        cur = await ctx.state.get(uid)
        if cur is None or cur.flow != "ADD_ADMIN_ID" or cur.data.get("nonce") != nonce:
            return
        await ctx.state.clear(uid)
        if not await ctx.db.is_admin(uid):
            return
        text, markup = await _render_admins_list(ctx, uid, page=0)
        timed_out_text = f"Timed out waiting for user id.\n\n{text}"
        try:
            await with_flood_wait(
                lambda: ctx.manager.edit_message_text(
                    chat_id=prompt_chat_id,
                    message_id=prompt_msg_id,
                    text=small_caps(timed_out_text),
                    parse_mode=enums.ParseMode.HTML,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                    reply_markup=markup,
                )
            )
            return
        except errors.MessageNotModified:
            return
        except Exception:
            pass
        await send_ui(ctx.manager, prompt_chat_id, timed_out_text, reply_markup=markup)
    except asyncio.CancelledError:
        return


async def handle_admin_id_input(
    ctx: AppContext,
    message: Message,
    uid: int,
    state: UserFlowState,
) -> None:
    """Process a numeric user ID sent during the Add Admin flow."""
    if not await can_manage_admins(ctx, uid):
        await ctx.state.clear(uid)
        await reply_ui(message, "Only the owner can manage admins.")
        return

    expires_at = state.data.get("expires_at")
    if expires_at is not None and time.monotonic() > float(expires_at):
        await ctx.state.clear(uid)
        text, markup = await _render_admins_list(ctx, uid, page=0)
        await reply_ui(message, f"Timed out waiting for user id.\n\n{text}", reply_markup=markup)
        return

    raw = (message.text or "").strip()
    if not raw.isascii() or not raw.isdigit() or int(raw) <= 0:
        await reply_ui(
            message,
            "Invalid user id. Send a positive numeric Telegram user id (e.g. <code>123456789</code>) or tap Cancel.",
        )
        return

    target_id = int(raw)
    if await ctx.db.get_admin(target_id) is not None:
        await reply_ui(message, "Already an admin. Send another user id or tap Cancel.")
        return

    name = await _resolve_user_name(ctx, target_id)
    try:
        await ctx.db.add_admin(user_id=target_id, name=name, added_by=uid, role="admin")
    except Exception:
        await reply_ui(message, "Already an admin. Send another user id or tap Cancel.")
        return

    await ctx.state.clear(uid)

    actor_str = await _actor_label(ctx, uid)
    await ctx.logger_service.log_audit(f"Admin added: {esc(name)} ({target_id}) by {esc(actor_str)}")

    # Silently attempt to notify the new admin; ignore DM failures (user hasn't started bot, blocked, etc.)
    try:
        await send_ui(ctx.manager, target_id, "You have been added as an admin")
    except Exception:
        pass

    text, markup = await _render_admins_list(ctx, uid, page=0)
    await reply_ui(message, f"<b>Admin added</b>\n\n{text}", reply_markup=markup)


def register_admin_handlers(app: Client, ctx: AppContext) -> None:
    """Register Settings > Admins callbacks."""

    @app.on_callback_query(filters.regex(r"^adm_list:(\d+)$"))
    async def cb_admins_list(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        page = int(query.matches[0].group(1))
        text, markup = await _render_admins_list(ctx, uid, page=page)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^adm:(-?\d+)$"))
    async def cb_admin_detail(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        target_id = int(query.matches[0].group(1))
        adm = await ctx.db.get_admin(target_id)
        if adm is None:
            await answer_ui(query, "Admin not found.", show_alert=True)
            text, markup = await _render_admins_list(ctx, uid, page=0)
            await edit_ui(query, text, reply_markup=markup)
            return
        can_manage = await can_manage_admins(ctx, uid)
        text, markup = admin_detail_menu(
            admin=adm,
            owner_id=ctx.config.owner_id,
            viewer_id=uid,
            can_manage=can_manage,
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^adm_add$"))
    async def cb_admin_add(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if not await can_manage_admins(ctx, uid):
            await answer_ui(query, "Only the owner can manage admins.", show_alert=True)
            return

        nonce = uuid4().hex
        timeout_s = float(ctx.config.admin_add_timeout_seconds)
        prompt_chat_id = int(query.message.chat.id)
        prompt_msg_id = int(query.message.id)

        timeout_task = asyncio.create_task(
            _add_admin_timeout_watcher(ctx, uid, nonce, prompt_chat_id, prompt_msg_id, timeout_s),
            name=f"admin_add_timeout_{uid}",
        )
        await ctx.state.set(
            uid,
            "ADD_ADMIN_ID",
            data={
                "nonce": nonce,
                "expires_at": time.monotonic() + timeout_s,
                "prompt_chat_id": prompt_chat_id,
                "prompt_msg_id": prompt_msg_id,
                "timeout_task": timeout_task,
            },
        )

        text, markup = admin_add_prompt_menu()
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^adm_cancel$"))
    async def cb_admin_cancel(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.clear(uid)
        text, markup = await _render_admins_list(ctx, uid, page=0)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Cancelled.")

    @app.on_callback_query(filters.regex(r"^adm_del:(-?\d+)$"))
    async def cb_admin_delete_ask(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if not await can_manage_admins(ctx, uid):
            await answer_ui(query, "Only the owner can manage admins.", show_alert=True)
            return

        target_id = int(query.matches[0].group(1))
        if target_id == int(ctx.config.owner_id):
            await answer_ui(query, "The owner cannot be deleted.", show_alert=True)
            return
        if target_id == uid:
            await answer_ui(query, "You cannot delete yourself.", show_alert=True)
            return

        adm = await ctx.db.get_admin(target_id)
        if adm is None:
            await answer_ui(query, "Admin not found.", show_alert=True)
            text, markup = await _render_admins_list(ctx, uid, page=0)
            await edit_ui(query, text, reply_markup=markup)
            return
        if adm.get("role") == "owner":
            await answer_ui(query, "The owner cannot be deleted.", show_alert=True)
            return

        text, markup = admin_delete_confirm_menu(adm)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^adm_del_yes:(-?\d+)$"))
    async def cb_admin_delete_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if not await can_manage_admins(ctx, uid):
            await answer_ui(query, "Only the owner can manage admins.", show_alert=True)
            return

        target_id = int(query.matches[0].group(1))
        if target_id == int(ctx.config.owner_id):
            await answer_ui(query, "The owner cannot be deleted.", show_alert=True)
            return
        if target_id == uid:
            await answer_ui(query, "You cannot delete yourself.", show_alert=True)
            return

        adm = await ctx.db.get_admin(target_id)
        if adm is None:
            await answer_ui(query, "Admin already removed.", show_alert=True)
            text, markup = await _render_admins_list(ctx, uid, page=0)
            await edit_ui(query, text, reply_markup=markup)
            return
        if adm.get("role") == "owner":
            await answer_ui(query, "The owner cannot be deleted.", show_alert=True)
            return

        removed_name = (adm.get("name") or "").strip() or "Unknown"
        await ctx.db.delete_admin(target_id)
        # Immediate lockout: clear any in-progress conversational state for the removed user.
        # Running jobs are intentionally NOT cancelled.
        await ctx.state.clear(target_id)

        actor_str = await _actor_label(ctx, uid)
        await ctx.logger_service.log_audit(
            f"Admin removed: {esc(removed_name)} ({target_id}) by {esc(actor_str)}"
        )

        text, markup = await _render_admins_list(ctx, uid, page=0)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Admin removed.")
