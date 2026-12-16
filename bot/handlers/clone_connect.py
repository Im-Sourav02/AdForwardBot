"""Callbacks for interactive same-name clone matching, non-empty leveling choice, and fallback create."""

from __future__ import annotations

from pyrogram import Client, filters
from pyrogram.types import CallbackQuery

from bot.app import AppContext
from bot.handlers.common import require_admin_callback
from bot.ui.sender import answer_ui, edit_ui
from bot.utils.fonts import esc


def register_clone_connect_handlers(app: Client, ctx: AppContext) -> None:
    """Register cn_pick / cn_new / cn_level / cn_skip admin callbacks."""

    @app.on_callback_query(filters.regex(r"^cn_pick:([A-Za-z0-9_-]+):(-?\d+)$"))
    async def cb_clone_connect_pick(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        clone_job = query.matches[0].group(1)
        channel_id = int(query.matches[0].group(2))
        await answer_ui(query, "Checking selected channel...")
        tag, msg, followup = await ctx.queue_service.resolve_pick_candidate(clone_job, channel_id)
        if followup is not None:
            text, markup = followup
            await edit_ui(query, text, reply_markup=markup)
            return
        if tag == "connected":
            await edit_ui(query, f"<b>Connected Existing Clone</b>\n\n{esc(msg)}")
        else:
            await edit_ui(query, f"<b>Choice Update</b>\n\n{esc(msg)}")

    @app.on_callback_query(filters.regex(r"^cn_level:([A-Za-z0-9_-]+)$"))
    async def cb_clone_connect_level(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        clone_job = query.matches[0].group(1)
        await answer_ui(query, "Connecting channel and starting catch-up...")
        ok, msg, followup = await ctx.queue_service.resolve_nonempty_action(clone_job, skip_level=False)
        if followup is not None:
            text, markup = followup
            await edit_ui(query, text, reply_markup=markup)
            return
        hdr = "<b>Clone Connected</b>" if ok else "<b>Connect Failed</b>"
        await edit_ui(query, f"{hdr}\n\n{esc(msg)}")

    @app.on_callback_query(filters.regex(r"^cn_skip:([A-Za-z0-9_-]+)$"))
    async def cb_clone_connect_skip(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        clone_job = query.matches[0].group(1)
        await answer_ui(query, "Connecting channel (live-only mode)...")
        ok, msg, followup = await ctx.queue_service.resolve_nonempty_action(clone_job, skip_level=True)
        if followup is not None:
            text, markup = followup
            await edit_ui(query, text, reply_markup=markup)
            return
        hdr = "<b>Clone Connected (Live Only)</b>" if ok else "<b>Connect Failed</b>"
        await edit_ui(query, f"{hdr}\n\n{esc(msg)}")

    @app.on_callback_query(filters.regex(r"^cn_new:([A-Za-z0-9_-]+)$"))
    async def cb_clone_connect_new(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        clone_job = query.matches[0].group(1)
        ok, msg = await ctx.queue_service.resolve_create_new(clone_job)
        if not ok:
            await answer_ui(query, msg, show_alert=True)
            return
        await answer_ui(query, "Queued new channel creation.")
        await edit_ui(query, f"<b>Creating New Clone</b>\n\n{esc(msg)}")
