"""Handlers for Account > Channels clone status, Unlink/Relink, Channel Mode, and Remove."""

from __future__ import annotations

import asyncio
import time
from typing import Any

from pyrogram import Client, filters
from pyrogram.types import CallbackQuery, InlineKeyboardMarkup

from bot.app import AppContext
from bot.handlers.common import require_admin_callback
from bot.services.forwarder import format_duration
from bot.ui.menus import (
    account_clones_menu,
    clone_detail_menu,
    clone_mode_menu,
    clone_mode_off_confirm_menu,
    clone_relink_channels_menu,
    clone_relink_strategy_menu,
    clone_remove_confirm_menu,
    clone_unlink_confirm_menu,
)
from bot.ui.sender import answer_ui, edit_ui
from bot.utils.fonts import esc, small_caps


async def _build_clone_detail_view(
    ctx: AppContext,
    cid: int,
) -> tuple[str, InlineKeyboardMarkup] | None:
    cl = await ctx.db.get_clone_link(cid)
    if cl is None:
        return None
    cursor = int(cl.get("cursor_main_id") or 0)
    head = int(cl.get("head_main_id") or 0)
    rem = max(0, head - cursor)
    eta_text: str | None = None
    if rem > 0:
        rate = (
            max(0.2, float(ctx.engine.lane_limiter.current_rate(cid)))
            if hasattr(ctx.engine, "lane_limiter")
            else max(0.2, float(ctx.config.lane_start_rate))
        )
        eta_text = format_duration(rem / rate)
    return clone_detail_menu(cl, eta_text=eta_text)


def _snapshot_key(text: str, markup: InlineKeyboardMarkup) -> str:
    return small_caps(text) + "|" + "|".join(
        f"{b.text}:{b.callback_data}"
        for row in markup.inline_keyboard
        for b in row
    )


async def _clone_status_refresh_loop(
    ctx: AppContext,
    query: CallbackQuery,
    cid: int,
    initial_key: str,
) -> None:
    """Auto-refresh the clone status card every 5s (only on change) up to 10 minutes."""
    interval = max(1.0, float(ctx.config.account_status_refresh_seconds))
    timeout_s = max(interval, float(ctx.config.account_status_timeout_seconds))
    started = time.monotonic()
    last_key = initial_key
    try:
        while time.monotonic() - started < timeout_s:
            await asyncio.sleep(interval)
            snap = await _build_clone_detail_view(ctx, cid)
            if snap is None:
                return
            text, markup = snap
            cur_key = _snapshot_key(text, markup)
            if cur_key != last_key:
                try:
                    await edit_ui(query, text, reply_markup=markup)
                    last_key = cur_key
                except Exception:
                    return
    except asyncio.CancelledError:
        return


async def _show_clone_detail_and_watch(
    ctx: AppContext,
    uid: int,
    query: CallbackQuery,
    cid: int,
) -> None:
    snap = await _build_clone_detail_view(ctx, cid)
    if snap is None:
        await answer_ui(query, "Clone channel not found.", show_alert=True)
        return
    text, markup = snap
    await edit_ui(query, text, reply_markup=markup)
    watcher = asyncio.create_task(
        _clone_status_refresh_loop(ctx, query, cid, _snapshot_key(text, markup)),
        name=f"clone_watch_{uid}_{cid}",
    )
    ctx.register_account_status_watch(uid, watcher)


async def _show_account_clones_page(
    ctx: AppContext,
    query: CallbackQuery,
    acc_id: int,
    page: int,
) -> None:
    acc = await ctx.db.get_account(acc_id)
    if acc is None:
        await answer_ui(query, "Account not found.", show_alert=True)
        return
    clones, clamped, total_pages, total_count = await ctx.db.list_clone_links_page(
        acc_id, page, page_size=8
    )
    text, markup = account_clones_menu(acc, clones, clamped, total_pages, total_count)
    await edit_ui(query, text, reply_markup=markup)


def register_clone_channel_handlers(app: Client, ctx: AppContext) -> None:
    """Register Account > Channels (clone status, unlink/relink, mode, remove) callbacks."""

    @app.on_callback_query(filters.regex(r"^acc_ch:(-?\d+):(\d+)$"))
    async def cb_account_clones_page(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        acc_id = int(query.matches[0].group(1))
        page = int(query.matches[0].group(2))
        await _show_account_clones_page(ctx, query, acc_id, page)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^cl:(-?\d+)$"))
    async def cb_clone_detail(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.clear(uid)
        cid = int(query.matches[0].group(1))
        await _show_clone_detail_and_watch(ctx, uid, query, cid)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^cl_unlink:(-?\d+)$"))
    async def cb_clone_unlink(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        cl = await ctx.db.get_clone_link(cid)
        if cl is None:
            await answer_ui(query, "Clone channel not found.", show_alert=True)
            return
        text, markup = clone_unlink_confirm_menu(cl)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^cl_unlink_yes:(-?\d+)$"))
    async def cb_clone_unlink_yes(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        cl = await ctx.db.get_clone_link(cid)
        if cl is None:
            await answer_ui(query, "Clone channel not found.", show_alert=True)
            return
        await ctx.clone_sync.unlink_clone(cid)
        await answer_ui(query, "Clone unlinked.", show_alert=True)
        await _show_clone_detail_and_watch(ctx, uid, query, cid)

    @app.on_callback_query(filters.regex(r"^cl_link:(-?\d+)$"))
    async def cb_clone_link_menu(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        cl = await ctx.db.get_clone_link(cid)
        if cl is None:
            await answer_ui(query, "Clone channel not found.", show_alert=True)
            return
        channels = await ctx.db.list_channels()
        text, markup = clone_relink_channels_menu(cl, channels)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^cl_pick:(-?\d+):(-?\d+)$"))
    async def cb_clone_pick_main(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        main_id = int(query.matches[0].group(2))
        cl = await ctx.db.get_clone_link(cid)
        main_ch = await ctx.db.get_channel(main_id)
        if cl is None or main_ch is None:
            await answer_ui(query, "Clone or destination channel not found.", show_alert=True)
            return
        head = await ctx.clone_sync.fetch_latest_main_id(main_id)
        await ctx.state.set(
            uid,
            "CL_RELINK",
            {"clone_channel_id": cid, "main_channel_id": main_id},
        )
        text, markup = clone_relink_strategy_menu(cl, main_ch, head)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    async def _complete_relink(query: CallbackQuery, uid: int, cid: int, *, level_up: bool) -> None:
        st = await ctx.state.get(uid)
        if st is None or st.flow != "CL_RELINK" or int(st.data.get("clone_channel_id", 0)) != cid:
            await answer_ui(query, "Selection expired. Choose a channel again.", show_alert=True)
            cl = await ctx.db.get_clone_link(cid)
            if cl is not None:
                channels = await ctx.db.list_channels()
                text, markup = clone_relink_channels_menu(cl, channels)
                await edit_ui(query, text, reply_markup=markup)
            return
        main_id = int(st.data["main_channel_id"])
        await ctx.state.clear(uid)
        ok, summary = await ctx.clone_sync.relink_clone(cid, main_id, level_up=level_up)
        if ok:
            ctx.engine.wake_lanes()
        await answer_ui(query, summary[:190], show_alert=True)
        await _show_clone_detail_and_watch(ctx, uid, query, cid)

    @app.on_callback_query(filters.regex(r"^cl_level:(-?\d+)$"))
    async def cb_clone_relink_level(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        await _complete_relink(query, uid, cid, level_up=True)

    @app.on_callback_query(filters.regex(r"^cl_skip:(-?\d+)$"))
    async def cb_clone_relink_skip(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        await _complete_relink(query, uid, cid, level_up=False)

    @app.on_callback_query(filters.regex(r"^cl_mode:(-?\d+)$"))
    async def cb_clone_mode(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.clear(uid)
        cid = int(query.matches[0].group(1))
        cl = await ctx.db.get_clone_link(cid)
        if cl is None:
            await answer_ui(query, "Clone channel not found.", show_alert=True)
            return
        text, markup = clone_mode_menu(cl, bool(cl.get("approve_only", False)))
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^cl_apr:(-?\d+)$"))
    async def cb_clone_approve_toggle(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        cl = await ctx.db.get_clone_link(cid)
        if cl is None:
            await answer_ui(query, "Clone channel not found.", show_alert=True)
            return

        current_on = bool(cl.get("approve_only", False))
        if not current_on:
            await ctx.state.clear(uid)
            await answer_ui(query, "Enabling Approve new members...")
            ok, summary = await ctx.clone_sync.set_clone_approve_only(cid, enable=True)
            fresh = await ctx.db.get_clone_link(cid) or cl
            text, markup = clone_mode_menu(fresh, bool(fresh.get("approve_only", False)))
            status_hdr = "Result: <b>Done</b>" if ok else "Result: <b>Completed with notes</b>"
            await edit_ui(query, f"{text}\n\n{status_hdr}\n{esc(summary)}", reply_markup=markup)
            return

        # Disabling requires explicit "Sure?" confirmation first
        st = await ctx.state.get(uid)
        if st is None or st.flow != "CL_APR_OFF_CONFIRM" or int(st.data.get("clone_channel_id", 0)) != cid:
            await ctx.state.set(
                uid,
                "CL_APR_OFF_CONFIRM",
                {"clone_channel_id": cid},
            )
            text, markup = clone_mode_off_confirm_menu(cl)
            await edit_ui(query, text, reply_markup=markup)
            await answer_ui(query)
            return

        await ctx.state.clear(uid)
        await answer_ui(query, "Disabling Approve new members...")
        ok, summary = await ctx.clone_sync.set_clone_approve_only(cid, enable=False)
        fresh = await ctx.db.get_clone_link(cid) or cl
        text, markup = clone_mode_menu(fresh, bool(fresh.get("approve_only", False)))
        status_hdr = "Result: <b>Disabled</b>" if ok else "Result: <b>Completed with notes</b>"
        await edit_ui(query, f"{text}\n\n{status_hdr}\n{esc(summary)}", reply_markup=markup)

    @app.on_callback_query(filters.regex(r"^cl_rm:(-?\d+)$"))
    async def cb_clone_remove(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        cl = await ctx.db.get_clone_link(cid)
        if cl is None:
            await answer_ui(query, "Clone channel not found.", show_alert=True)
            return
        text, markup = clone_remove_confirm_menu(cl)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^cl_rm_yes:(-?\d+)$"))
    async def cb_clone_remove_yes(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        cid = int(query.matches[0].group(1))
        cl = await ctx.db.get_clone_link(cid)
        if cl is None:
            await answer_ui(query, "Clone channel not found.", show_alert=True)
            return
        acc_id = int(cl["account_id"])
        await ctx.clone_sync.remove_clone(cid)
        await answer_ui(query, "Clone mapping removed (Telegram channel kept).", show_alert=True)
        await _show_account_clones_page(ctx, query, acc_id, 0)
