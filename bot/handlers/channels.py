"""Destination channel management handlers (bulk add via /stop, paging, disconnect)."""

from __future__ import annotations

from pyrogram import Client, filters
from pyrogram.enums import ButtonStyle
from pyrogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from bot.app import AppContext
from bot.handlers.common import require_admin_callback
from bot.services.clients import resolve_channel_safely
from bot.state import UserFlowState
from bot.ui.buttons import btn
from bot.ui.menus import (
    cancel_flow_menu,
    channel_detail_menu,
    channel_disconnect_confirm_menu,
    channels_menu,
)
from bot.ui.sender import answer_ui, edit_ui, reply_ui
from bot.utils.flood import format_rpc_error
from bot.utils.fonts import esc
from bot.utils.links import extract_forwarded_channel, parse_channel_id_input


async def _show_channels_page(ctx: AppContext, query: CallbackQuery, page: int) -> None:
    items, clamped, total_pages = await ctx.db.list_channels_page(page, page_size=8)
    total_count = await ctx.db.channels.count_documents({})
    text, markup = channels_menu(items, clamped, total_pages, total_count)
    await edit_ui(query, text, reply_markup=markup)


async def handle_channel_collection_input(
    ctx: AppContext,
    message: Message,
    uid: int,
    state: UserFlowState,
) -> None:
    """Collect a forwarded channel message or -100xxxxxxxxxx ID into state until /stop."""
    collected: dict[int, dict[str, object]] = state.data.setdefault("collected", {})

    fwd = extract_forwarded_channel(message)
    if fwd is not None:
        cid, title = fwd
    else:
        cid = parse_channel_id_input(message.text or "")
        if cid is None:
            await reply_ui(
                message,
                "Please forward a message from a channel or send a valid <code>-100...</code> channel ID. "
                "Send /stop when finished.",
            )
            return
        title = str(cid)
        try:
            chat = await resolve_channel_safely(ctx.manager, cid)
            title = getattr(chat, "title", None) or title
        except Exception:
            found = await ctx.user_sessions.find_session_for_chat(cid)
            if found is not None:
                _, chat = found
                title = getattr(chat, "title", None) or title

    collected[cid] = {"channel_id": cid, "title": title, "type": "channel"}
    await reply_ui(
        message,
        f"Collected: <b>{esc(title)}</b> (<code>{cid}</code>)\n"
        f"Pending save count: <code>{len(collected)}</code>\n\n"
        "Send more channels or send /stop to save them in bulk.",
    )


async def handle_stop_channels(ctx: AppContext, message: Message, uid: int) -> None:
    """Save all collected channels to MongoDB in bulk, auto-promote bots, and enqueue clones."""
    state = await ctx.state.get(uid)
    if state is not None and state.flow == "CFGW_COLLECT":
        from bot.handlers.config_workers import handle_stop_config_workers

        await handle_stop_config_workers(ctx, message, uid)
        return
    if state is None or state.flow != "ADD_CHANNELS":
        await reply_ui(message, "No active channel collection session.")
        return

    collected: dict[int, dict[str, object]] = state.data.get("collected") or {}
    await ctx.state.clear(uid)

    if not collected:
        markup = InlineKeyboardMarkup([[btn("Back", "m:ch:0")]])
        await reply_ui(message, "No channels collected. Nothing was saved.", reply_markup=markup)
        return

    items = list(collected.values())
    new_count, total_processed = await ctx.db.bulk_upsert_channels(items)

    channel_ids = [int(it["channel_id"]) for it in items]
    async with ctx.promotion_guard():
        promoted_ok, promoted_total, promo_failures = await ctx.promoter.promote_all_bots_in_channels_detailed(
            channel_ids
        )
    saved_docs = await ctx.db.get_channels_by_ids(channel_ids)
    queued_clones = await ctx.queue_service.enqueue_for_destinations(saved_docs)

    summary = (
        f"<b>Channels Saved</b>\n\n"
        f"Added: <code>{new_count}</code> new (<code>{total_processed}</code> processed)\n"
        f"Worker promotions: <code>{promoted_ok}/{promoted_total}</code>\n"
        f"Backup clone creations queued: <code>{queued_clones}</code>"
    )
    if promo_failures and ctx.user_sessions.get_owner_session() is None:
        summary += "\n\nNote: Owner session not configured. Run Setup first so workers can be promoted."
    elif promo_failures:
        summary += "\n\nPromotion failures:\n" + "\n".join(f"• {esc(f)}" for f in promo_failures[:5])
    markup = InlineKeyboardMarkup(
        [
            [
                btn("Channels", "m:ch:0", style=ButtonStyle.PRIMARY),
                btn("Home", "m:home"),
            ]
        ]
    )
    await reply_ui(message, summary, reply_markup=markup)


def register_channel_handlers(app: Client, ctx: AppContext) -> None:
    """Register destination channel menu and disconnect callbacks."""

    @app.on_callback_query(filters.regex(r"^(?:m:ch|ch:p):(\d+)$"))
    async def cb_channels_list(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        page = int(query.matches[0].group(1))
        await _show_channels_page(ctx, query, page)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^ch:add$"))
    async def cb_channels_add(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.set(uid, "ADD_CHANNELS", data={"collected": {}})
        text, markup = cancel_flow_menu(
            "<b>Add Destination Channels</b>\n\n"
            "Forward any message from each destination channel, or send its "
            "<code>-100xxxxxxxxxx</code> channel ID.\n\n"
            "Send /stop when finished to save all collected channels in bulk."
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^ch:v:(-?\d+)$"))
    async def cb_channel_detail(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        ch = await ctx.db.get_channel(cid)
        if ch is None:
            await answer_ui(query, "Channel not found.", show_alert=True)
            await _show_channels_page(ctx, query, 0)
            return
        text, markup = channel_detail_menu(ch)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^ch:dc:(-?\d+)$"))
    async def cb_channel_disconnect_ask(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        if await ctx.db.is_channel_used_by_running_job(cid):
            await answer_ui(
                query,
                "Cannot disconnect channel while a running job uses it.",
                show_alert=True,
            )
            return
        ch = await ctx.db.get_channel(cid)
        if ch is None:
            await answer_ui(query, "Channel not found.", show_alert=True)
            await _show_channels_page(ctx, query, 0)
            return
        text, markup = channel_disconnect_confirm_menu(ch)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^ch:dcc:(-?\d+)$"))
    async def cb_channel_disconnect_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        if await ctx.db.is_channel_used_by_running_job(cid):
            await answer_ui(
                query,
                "Cannot disconnect channel while a running job uses it.",
                show_alert=True,
            )
            return
        ch = await ctx.db.get_channel(cid)
        if ch is None:
            await answer_ui(query, "Channel already disconnected.", show_alert=True)
            await _show_channels_page(ctx, query, 0)
            return

        revoked = 0
        try:
            revoked = await ctx.promoter.revoke_all_bots_in_channel(cid)
        except Exception as exc:
            await answer_ui(query, f"Warning revoking admins: {format_rpc_error(exc)}")

        await ctx.db.delete_channel(cid)
        await answer_ui(query, f"Channel disconnected (revoked {revoked} worker admins).")
        await _show_channels_page(ctx, query, 0)
