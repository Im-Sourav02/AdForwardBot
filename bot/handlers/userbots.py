"""Owner-only Userbots management (/login, /logout, Settings > Userbots)."""

from __future__ import annotations

import logging
from typing import Any

from pyrogram import Client, filters
from pyrogram.types import CallbackQuery, Message

from bot.app import AppContext
from bot.handlers.common import require_admin_callback, require_admin_message
from bot.handlers.setup import start_userbot_login_flow
from bot.ui.menus import userbot_detail_menu, userbot_logout_confirm_menu, userbots_menu
from bot.ui.sender import answer_ui, edit_ui, reply_ui
from bot.utils.flood import with_flood_wait

log = logging.getLogger(__name__)


async def _show_userbots_page(
    ctx: AppContext,
    target: CallbackQuery | Message,
    page: int = 0,
    *,
    is_reply: bool = False,
) -> None:
    docs, clamped, total_pages, total_count = await ctx.db.list_userbots_page(page, page_size=8)
    text, markup = userbots_menu(docs, clamped, total_pages, total_count)
    if is_reply:
        await reply_ui(target, text, reply_markup=markup)
    else:
        await edit_ui(target, text, reply_markup=markup)


async def _check_session_valid(ctx: AppContext, acc: dict[str, Any]) -> bool:
    """Validate stored Telegram session using get_me."""
    uid = int(acc["user_id"])
    client = ctx.user_sessions.get_session(uid)
    if client is None:
        try:
            sess_str = ctx.cipher.decrypt(acc["session_enc"])
            client = await ctx.user_sessions.add_session(uid, sess_str)
        except Exception:
            return False
    try:
        me = await with_flood_wait(client.get_me, method="get_me", bot_name=str(acc.get("name") or uid))
        return me is not None
    except Exception:
        return False


async def _check_logout_blockers(ctx: AppContext, acc: dict[str, Any]) -> str | None:
    """Return blocking reason string if account cannot be logged out right now."""
    aid = int(acc["user_id"])
    is_owner = bool(acc.get("is_owner") or acc.get("role") == "main")
    if is_owner and ctx.is_promotion_running():
        return "Cannot log out owner session while a worker promotion run is in progress."

    reasons = await ctx.db.find_userbot_usage(aid)
    if ctx.standalone_delete.is_account_busy(aid):
        reasons.append("active /delete job")
    if reasons:
        return f"Cannot log out while in use: {'; '.join(reasons)}."
    return None


def register_userbot_handlers(app: Client, ctx: AppContext) -> None:
    """Register /login, /logout, and Settings > Userbots inline callbacks."""

    @app.on_message(filters.private & filters.command("login"), group=0)
    async def cmd_login(_client: Client, message: Message) -> None:
        uid = await require_admin_message(ctx, message)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await reply_ui(message, "Only the owner can add userbots.")
            return
        ok, err = await start_userbot_login_flow(ctx, uid, int(message.chat.id))
        if not ok:
            await reply_ui(message, err)

    @app.on_message(filters.private & filters.command("logout"), group=0)
    async def cmd_logout(_client: Client, message: Message) -> None:
        uid = await require_admin_message(ctx, message)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await reply_ui(message, "Only the owner can manage userbots.")
            return
        await _show_userbots_page(ctx, message, page=0, is_reply=True)

    @app.on_callback_query(filters.regex(r"^ub_list:(\d+)$"))
    async def cb_userbots_list(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can manage userbots.", show_alert=True)
            return
        page = int(query.matches[0].group(1))
        await _show_userbots_page(ctx, query, page=page)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^ub_add$"))
    async def cb_userbot_add(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can add userbots.", show_alert=True)
            return
        ok, err = await start_userbot_login_flow(
            ctx,
            uid,
            int(query.message.chat.id),
            edit_message=query.message,
        )
        if not ok:
            await answer_ui(query, err, show_alert=True)
            return
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^ub:(-?\d+)$"))
    async def cb_userbot_detail(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can manage userbots.", show_alert=True)
            return
        aid = int(query.matches[0].group(1))
        acc = await ctx.db.get_account(aid)
        if acc is None or acc.get("role") not in ("userbot", "main"):
            await answer_ui(query, "Userbot not found.", show_alert=True)
            await _show_userbots_page(ctx, query, page=0)
            return
        is_valid = await _check_session_valid(ctx, acc)
        text, markup = userbot_detail_menu(acc, is_valid=is_valid)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^ub_logout:(-?\d+)$"))
    async def cb_userbot_logout_ask(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can manage userbots.", show_alert=True)
            return
        aid = int(query.matches[0].group(1))
        acc = await ctx.db.get_account(aid)
        if acc is None or acc.get("role") not in ("userbot", "main"):
            await answer_ui(query, "Userbot not found.", show_alert=True)
            await _show_userbots_page(ctx, query, page=0)
            return

        blocker = await _check_logout_blockers(ctx, acc)
        if blocker:
            await answer_ui(query, blocker[:200], show_alert=True)
            return

        text, markup = userbot_logout_confirm_menu(acc)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^ub_logout_yes:(-?\d+)$"))
    async def cb_userbot_logout_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can manage userbots.", show_alert=True)
            return
        aid = int(query.matches[0].group(1))
        acc = await ctx.db.get_account(aid)
        if acc is None or acc.get("role") not in ("userbot", "main"):
            await answer_ui(query, "Userbot already logged out.", show_alert=True)
            await _show_userbots_page(ctx, query, page=0)
            return

        blocker = await _check_logout_blockers(ctx, acc)
        if blocker:
            await answer_ui(query, blocker[:200], show_alert=True)
            return

        client = ctx.user_sessions.get_session(aid)
        if client is not None and hasattr(client, "log_out"):
            try:
                await with_flood_wait(
                    client.log_out,
                    method="log_out",
                    bot_name=str(acc.get("name") or aid),
                )
            except Exception as exc:
                log.warning("Telegram log_out() failed for userbot %s (continuing cleanup): %s", aid, exc)

        await ctx.user_sessions.remove_session(aid)
        await ctx.db.delete_account_session(aid)
        await answer_ui(query, "Logged out.")
        await _show_userbots_page(ctx, query, page=0)
