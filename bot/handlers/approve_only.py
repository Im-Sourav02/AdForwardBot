"""Owner-only Approve-Only joining handlers (/approveonly and Settings > Approve Only)."""

from __future__ import annotations

import logging
import time

from pyrogram import Client, enums, filters
from pyrogram.enums import ButtonStyle
from pyrogram.types import CallbackQuery, InlineKeyboardMarkup, LinkPreviewOptions, Message

from bot.app import AppContext
from bot.handlers.common import require_admin_callback, require_admin_message
from bot.handlers.config_workers import _resolve_main_session
from bot.ui.buttons import btn
from bot.ui.menus import (
    approve_only_confirm_keyboard,
    approve_only_confirm_menu,
    approve_only_need_setup_menu,
    settings_menu,
    start_menu,
)
from bot.ui.sender import answer_ui, edit_markup_ui, edit_ui, reply_ui
from bot.utils.flood import with_flood_wait
from bot.utils.fonts import small_caps

log = logging.getLogger(__name__)


async def _ensure_owner_private_message(ctx: AppContext, message: Message) -> int | None:
    """Enforce admin + owner + private chat checks for message entrypoints."""
    if getattr(message.chat, "type", None) != enums.ChatType.PRIVATE:
        return None
    uid = await require_admin_message(ctx, message)
    if uid is None:
        return None
    if uid != int(ctx.config.owner_id):
        await reply_ui(message, "Only the owner can use Approve Only.")
        return None
    return uid


async def _ensure_owner_private_callback(ctx: AppContext, query: CallbackQuery) -> int | None:
    """Enforce admin + owner + private chat checks on EVERY callback."""
    msg = getattr(query, "message", None)
    chat_type = getattr(getattr(msg, "chat", None), "type", None)
    if chat_type is not None and chat_type != enums.ChatType.PRIVATE:
        await answer_ui(query, "Use Approve Only in private chat.", show_alert=True)
        return None
    uid = await require_admin_callback(ctx, query)
    if uid is None:
        return None
    if uid != int(ctx.config.owner_id):
        await answer_ui(query, "Only the owner can use Approve Only.", show_alert=True)
        return None
    return uid


async def _open_approve_only_confirm(
    ctx: AppContext,
    uid: int,
    *,
    reply_target: Message | None = None,
    query_target: CallbackQuery | None = None,
) -> None:
    """Validate owner session & saved destinations, then display confirmation screen."""
    owner_sess = await _resolve_main_session(ctx)
    if owner_sess is None:
        text, markup = approve_only_need_setup_menu()
        if query_target is not None:
            await edit_ui(query_target, text, reply_markup=markup)
            await answer_ui(query_target, "Run Setup first", show_alert=True)
        elif reply_target is not None:
            await reply_ui(reply_target, text, reply_markup=markup)
        return

    channels = await ctx.approve_only.resolve_saved_destinations(owner_sess)
    if not channels:
        msg = "No saved destination channels found. Add destination channels first."
        if query_target is not None:
            await answer_ui(query_target, msg, show_alert=True)
        elif reply_target is not None:
            await reply_ui(reply_target, msg)
        return

    apply_to_invites = True
    await ctx.state.set(
        uid,
        "AO_CONFIRM",
        data={"apply_to_invites": apply_to_invites},
    )
    text, markup = approve_only_confirm_menu(channels, apply_to_invites=apply_to_invites)
    if query_target is not None:
        await edit_ui(query_target, text, reply_markup=markup)
        await answer_ui(query_target)
    elif reply_target is not None:
        await reply_ui(reply_target, text, reply_markup=markup)


def register_approve_only_handlers(app: Client, ctx: AppContext) -> None:
    """Register /approveonly command and Settings > Approve Only inline handlers."""

    @app.on_message(filters.private & filters.command("approveonly"), group=0)
    async def cmd_approve_only(_client: Client, message: Message) -> None:
        uid = await _ensure_owner_private_message(ctx, message)
        if uid is None:
            return
        await _open_approve_only_confirm(ctx, uid, reply_target=message)

    @app.on_callback_query(filters.regex(r"^ao_start$"))
    async def cb_approve_only_start(_client: Client, query: CallbackQuery) -> None:
        uid = await _ensure_owner_private_callback(ctx, query)
        if uid is None:
            return
        await _open_approve_only_confirm(ctx, uid, query_target=query)

    @app.on_callback_query(filters.regex(r"^ao_links_toggle$"))
    async def cb_approve_only_toggle(_client: Client, query: CallbackQuery) -> None:
        uid = await _ensure_owner_private_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or state.flow != "AO_CONFIRM":
            await answer_ui(query, "Approve Only confirmation expired. Open it again.", show_alert=True)
            return

        new_val = not bool(state.data.get("apply_to_invites", True))
        state.data["apply_to_invites"] = new_val
        markup = approve_only_confirm_keyboard(new_val)
        await edit_markup_ui(query, markup)
        await answer_ui(query, f"Apply to existing invite links: {'ON' if new_val else 'OFF'}")

    @app.on_callback_query(filters.regex(r"^ao_cancel$"))
    async def cb_approve_only_cancel(_client: Client, query: CallbackQuery) -> None:
        uid = await _ensure_owner_private_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.clear(uid)
        settings = await ctx.db.get_settings()
        text, markup = settings_menu(settings)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Approve Only cancelled.")

    @app.on_callback_query(filters.regex(r"^ao_confirm$"))
    async def cb_approve_only_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await _ensure_owner_private_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or state.flow != "AO_CONFIRM":
            await answer_ui(query, "Approve Only confirmation expired. Open it again.", show_alert=True)
            return

        apply_to_invites = bool(state.data.get("apply_to_invites", True))

        owner_sess = await _resolve_main_session(ctx)
        if owner_sess is None:
            await ctx.state.clear(uid)
            text, markup = approve_only_need_setup_menu()
            await edit_ui(query, text, reply_markup=markup)
            await answer_ui(query, "Run Setup first", show_alert=True)
            return

        saved_channels = await ctx.db.list_channels()
        if not saved_channels:
            await ctx.state.clear(uid)
            await answer_ui(query, "No saved destination channels found.", show_alert=True)
            text, markup = start_menu()
            await edit_ui(query, text, reply_markup=markup)
            return

        await ctx.state.clear(uid)
        await answer_ui(query, "Applying approve-only settings...")

        total_n = len(saved_channels)
        progress_msg = await edit_ui(
            query,
            f"<b>Enabling Approve-Only</b>\n\n<code>0/{total_n}</code> channels done",
        )
        target_msg = progress_msg if hasattr(progress_msg, "edit_text") else query.message
        last_edit_ts = 0.0
        last_rendered = ""

        async def _on_progress(done_n: int, tot_n: int, _ch_title: str) -> None:
            nonlocal last_edit_ts, last_rendered
            now = time.monotonic()
            rendered = small_caps(
                f"<b>Enabling Approve-Only</b>\n\n<code>{done_n}/{tot_n}</code> channels done"
            )
            if rendered != last_rendered and (done_n == tot_n or (now - last_edit_ts >= 2.0)):
                try:
                    await with_flood_wait(
                        lambda t=rendered: target_msg.edit_text(
                            text=t,
                            parse_mode=enums.ParseMode.HTML,
                            link_preview_options=LinkPreviewOptions(is_disabled=True),
                        ),
                        method="edit_text",
                        chat_id=int(target_msg.chat.id),
                        bot_name="Manager",
                    )
                    last_edit_ts = now
                    last_rendered = rendered
                except Exception:
                    pass

        res = await ctx.approve_only.enable_approve_only_all(
            apply_to_invites=apply_to_invites,
            on_progress=_on_progress,
        )

        report_body = res.format_summary_html(include_note=True)
        report_markup = InlineKeyboardMarkup(
            [
                [
                    btn("Settings", "m:set", style=ButtonStyle.PRIMARY),
                    btn("Home", "m:home"),
                ]
            ]
        )
        await edit_ui(
            query,
            f"<b>Approve-Only Complete</b>\n\n{report_body}",
            reply_markup=report_markup,
        )
