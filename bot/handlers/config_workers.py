"""Owner-only Config Workers flow (Settings > Config Workers)."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any
from uuid import uuid4

from pyrogram import Client, enums, filters
from pyrogram.enums import ButtonStyle
from pyrogram.types import CallbackQuery, InlineKeyboardMarkup, LinkPreviewOptions, Message

from bot.app import AppContext
from bot.handlers.common import require_admin_callback
from bot.handlers.setup import _verify_existing_main_session
from bot.services.clients import resolve_channel_safely
from bot.services.promoter import CONFIG_WORKERS_PRIVILEGES
from bot.state import UserFlowState
from bot.ui.buttons import btn
from bot.ui.menus import (
    config_workers_confirm_menu,
    config_workers_need_setup_menu,
    config_workers_prompt_menu,
    settings_menu,
    start_menu,
)
from bot.ui.sender import answer_ui, edit_ui, reply_ui, send_ui
from bot.utils.flood import with_flood_wait
from bot.utils.fonts import esc, small_caps
from bot.utils.links import extract_forwarded_channel, parse_channel_id_input

log = logging.getLogger(__name__)


async def _clear_cfgw_state(ctx: AppContext, uid: int) -> None:
    """Delete collected channel IDs and clear Config Workers input state."""
    cur = await ctx.state.get(uid)
    if cur is not None:
        collected = cur.data.get("collected")
        if isinstance(collected, dict):
            collected.clear()
        cur.data.clear()
    await ctx.state.clear(uid)


async def _resolve_main_session(ctx: AppContext) -> Client | None:
    """Return ONLY the verified owner session client (Settings > Setup), never falling back."""
    owner_session = ctx.user_sessions.get_owner_session()
    if owner_session is not None:
        try:
            me = await with_flood_wait(owner_session.get_me, method="get_me", bot_name="OwnerUser")
            if me is not None:
                return owner_session
        except Exception:
            pass

    owner_acc = await ctx.db.get_owner_account()
    if owner_acc is not None and await _verify_existing_main_session(ctx, owner_acc):
        return ctx.user_sessions.get_owner_session()
    return None


async def _cfgw_timeout_watcher(
    ctx: AppContext,
    uid: int,
    nonce: str,
    timeout_seconds: float,
) -> None:
    """Cancel Config Workers after 5 minutes of inactivity and purge collected IDs."""
    try:
        await asyncio.sleep(timeout_seconds)
        cur = await ctx.state.get(uid)
        if cur is None or not cur.flow.startswith("CFGW_") or cur.data.get("nonce") != nonce:
            return
        chat_id = int(cur.data.get("chat_id") or uid)
        await _clear_cfgw_state(ctx, uid)
        await send_ui(ctx.manager, chat_id, "Config Workers timed out. All collected IDs were cleared.")
    except asyncio.CancelledError:
        return


async def handle_config_workers_input(
    ctx: AppContext,
    message: Message,
    uid: int,
    state: UserFlowState,
) -> None:
    """Collect -100... channel IDs or forwarded channel messages for Config Workers."""
    if uid != int(ctx.config.owner_id):
        await _clear_cfgw_state(ctx, uid)
        await reply_ui(message, "Only the owner can run Config Workers.")
        return

    collected: dict[int, dict[str, Any]] = state.data.setdefault("collected", {})
    fwd = extract_forwarded_channel(message)
    fwd_title: str | None = None
    if fwd is not None:
        cid, fwd_title = fwd
    else:
        cid = parse_channel_id_input(message.text or "")
        if cid is None:
            _, markup = config_workers_prompt_menu(len(collected))
            await reply_ui(
                message,
                "Invalid channel ID. Forward a channel message or send a valid <code>-100xxxxxxxxxx</code> ID, "
                "or send /stop when finished.",
                reply_markup=markup,
            )
            return

    if cid in collected:
        _, markup = config_workers_prompt_menu(len(collected))
        await reply_ui(
            message,
            f"Duplicate channel rejected: <code>{cid}</code> (collected: <code>{len(collected)}</code>).",
            reply_markup=markup,
        )
        return

    title = fwd_title or str(cid)
    main_session = await _resolve_main_session(ctx)
    if main_session is not None:
        try:
            chat = await resolve_channel_safely(main_session, cid)
            resolved_title = getattr(chat, "title", None)
            if resolved_title:
                title = str(resolved_title)
        except Exception:
            pass
    if title == str(cid):
        try:
            chat = await resolve_channel_safely(ctx.manager, cid)
            resolved_title = getattr(chat, "title", None)
            if resolved_title:
                title = str(resolved_title)
        except Exception:
            pass

    collected[cid] = {"channel_id": cid, "title": title}
    _, markup = config_workers_prompt_menu(len(collected))
    await reply_ui(
        message,
        f"Collected: <b>{esc(title)}</b> (<code>{cid}</code>)\n"
        f"Total collected: <code>{len(collected)}</code>\n\n"
        "Send more channel IDs/forwards, or send /stop when finished.",
        reply_markup=markup,
    )


async def handle_stop_config_workers(ctx: AppContext, message: Message, uid: int) -> None:
    """Finish collecting channels for Config Workers and show Yes/No/Home confirmation."""
    if uid != int(ctx.config.owner_id):
        await _clear_cfgw_state(ctx, uid)
        await reply_ui(message, "Only the owner can run Config Workers.")
        return

    state = await ctx.state.get(uid)
    if state is None or state.flow != "CFGW_COLLECT":
        await reply_ui(message, "No active Config Workers session.")
        return

    collected: dict[int, dict[str, Any]] = state.data.get("collected") or {}
    if not collected:
        _, markup = config_workers_prompt_menu(0)
        await reply_ui(
            message,
            "No channels collected yet. Send at least one channel ID or forwarded message, or tap Cancel.",
            reply_markup=markup,
        )
        return

    bots = await ctx.db.list_bots(enabled_only=True)
    if not bots:
        await _clear_cfgw_state(ctx, uid)
        await reply_ui(message, "No enabled worker bots found.")
        return

    main_session = await _resolve_main_session(ctx)
    if main_session is not None:
        for ch_info in collected.values():
            cid = int(ch_info["channel_id"])
            if not ch_info.get("title") or ch_info.get("title") == str(cid):
                try:
                    chat = await resolve_channel_safely(main_session, cid)
                    resolved = getattr(chat, "title", None)
                    if resolved:
                        ch_info["title"] = str(resolved)
                except Exception:
                    pass

    state.flow = "CFGW_CONFIRM"
    text, markup = config_workers_confirm_menu(list(collected.values()), len(bots))
    await reply_ui(message, text, reply_markup=markup)


def register_config_workers_handlers(app: Client, ctx: AppContext) -> None:
    """Register Settings > Config Workers callback handlers."""

    @app.on_callback_query(filters.regex(r"^set_cfgw$"))
    async def cb_config_workers_start(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can run Config Workers.", show_alert=True)
            return

        main_session = await _resolve_main_session(ctx)
        if main_session is None:
            text, markup = config_workers_need_setup_menu()
            await edit_ui(query, text, reply_markup=markup)
            await answer_ui(query)
            return

        bots = await ctx.db.list_bots(enabled_only=True)
        if not bots:
            await answer_ui(query, "No enabled worker bots found.", show_alert=True)
            await edit_ui(
                query,
                "No enabled worker bots found. Add or enable at least one worker bot first.",
                reply_markup=InlineKeyboardMarkup([[btn("Home", "cfgw_home")]]),
            )
            return

        chat_id = int(query.message.chat.id)
        nonce = uuid4().hex[:8]
        timeout_task = asyncio.create_task(
            _cfgw_timeout_watcher(ctx, uid, nonce, float(ctx.config.config_workers_timeout_seconds))
        )
        await ctx.state.set(
            uid,
            "CFGW_COLLECT",
            {
                "collected": {},
                "nonce": nonce,
                "chat_id": chat_id,
                "timeout_task": timeout_task,
            },
        )
        text, markup = config_workers_prompt_menu(0)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^cfgw_cancel$"))
    async def cb_config_workers_cancel(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can run Config Workers.", show_alert=True)
            return
        await _clear_cfgw_state(ctx, uid)
        settings = await ctx.db.get_settings()
        text, markup = settings_menu(settings)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Cancelled.")

    @app.on_callback_query(filters.regex(r"^cfgw_no$"))
    async def cb_config_workers_no(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can run Config Workers.", show_alert=True)
            return
        await _clear_cfgw_state(ctx, uid)
        settings = await ctx.db.get_settings()
        text, markup = settings_menu(settings)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Cancelled.")

    @app.on_callback_query(filters.regex(r"^cfgw_home$"))
    async def cb_config_workers_home(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await _clear_cfgw_state(ctx, uid)
        text, markup = start_menu()
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^cfgw_yes$"))
    async def cb_config_workers_yes(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can run Config Workers.", show_alert=True)
            return

        state = await ctx.state.get(uid)
        if state is None or state.flow != "CFGW_CONFIRM":
            await answer_ui(query, "Config Workers session expired.", show_alert=True)
            return

        collected_map = state.data.get("collected") or {}
        channels = [dict(ch) for ch in collected_map.values()]
        await _clear_cfgw_state(ctx, uid)

        if not channels:
            await answer_ui(query, "No channels collected.", show_alert=True)
            settings = await ctx.db.get_settings()
            text, markup = settings_menu(settings)
            await edit_ui(query, text, reply_markup=markup)
            return

        main_session = await _resolve_main_session(ctx)
        if main_session is None:
            text, markup = config_workers_need_setup_menu()
            await edit_ui(query, text, reply_markup=markup)
            await answer_ui(query, "Main session unavailable.", show_alert=True)
            return

        bots = await ctx.db.list_bots(enabled_only=True)
        if not bots:
            await answer_ui(query, "No enabled worker bots found.", show_alert=True)
            settings = await ctx.db.get_settings()
            text, markup = settings_menu(settings)
            await edit_ui(query, text, reply_markup=markup)
            return

        total = len(channels) * len(bots)
        await answer_ui(query, "Starting worker admin setup...")
        progress_msg = await edit_ui(
            query,
            f"<b>Configuring Workers</b>\n\nProgress: <code>0 / {total}</code>",
        )
        target_msg = progress_msg if hasattr(progress_msg, "edit_text") else query.message

        done_count = 0
        processed = 0
        failures: list[str] = []
        edit_interval = max(10.0, float(ctx.config.progress_edit_interval_seconds))
        last_edit_ts = 0.0
        last_text = ""

        async with ctx.promotion_guard():
            for ch in channels:
                cid = int(ch["channel_id"])
                ch_title = str(ch.get("title") or cid)
                for bot_doc in bots:
                    b_name = str(bot_doc.get("name") or f"Bot {bot_doc['bot_id']}")
                    ok, reason = await ctx.promoter.promote_bot_with_session(
                        main_session,
                        bot_doc,
                        cid,
                        privileges=CONFIG_WORKERS_PRIVILEGES,
                        record_dest=False,
                        session_role="owner",
                    )
                    processed += 1
                    if ok:
                        done_count += 1
                    else:
                        failures.append(f"• {esc(b_name)} in {esc(ch_title)} (<code>{cid}</code>): {esc(reason or 'Failed')}")

                    now = time.monotonic()
                    status_text = small_caps(
                        f"<b>Configuring Workers</b>\n\nProgress: <code>{processed} / {total}</code>"
                    )
                    if status_text != last_text and (now - last_edit_ts >= edit_interval or processed == total):
                        try:
                            await with_flood_wait(
                                lambda t=status_text: target_msg.edit_text(
                                    text=t,
                                    parse_mode=enums.ParseMode.HTML,
                                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                                ),
                                method="edit_text",
                                chat_id=int(target_msg.chat.id),
                                bot_name="Manager",
                            )
                            last_edit_ts = now
                            last_text = status_text
                        except Exception:
                            pass

                    await asyncio.sleep(0.5)

        lines = [f"<b>Config Workers Complete</b>\n\n<code>{done_count}</code> of <code>{total}</code> done"]
        if failures:
            lines.append("\n<b>Failed:</b>")
            lines.extend(failures[:25])
            if len(failures) > 25:
                lines.append(f"... and {len(failures) - 25} more.")

        report_markup = InlineKeyboardMarkup(
            [
                [btn("Settings", "m:set", style=ButtonStyle.PRIMARY), btn("Home", "cfgw_home")],
            ]
        )
        await edit_ui(query, "\n".join(lines), reply_markup=report_markup)
