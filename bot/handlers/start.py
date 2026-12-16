"""Start menu, /cancel, navigation home, and conversational router."""

from __future__ import annotations

from pyrogram import Client, filters
from pyrogram.types import CallbackQuery, Message

from bot.app import AppContext
from bot.handlers.accounts import handle_account_input
from bot.handlers.admins import handle_admin_id_input
from bot.handlers.channels import handle_channel_collection_input, handle_stop_channels
from bot.handlers.common import require_admin_callback, require_admin_message
from bot.handlers.config_workers import handle_config_workers_input
from bot.handlers.forward import handle_forward_link_input
from bot.handlers.settings import handle_bot_token_input, handle_caption_input
from bot.handlers.setup import handle_setup_input
from bot.handlers.standalone_delete import handle_delete_input
from bot.ui.menus import start_menu
from bot.ui.sender import answer_ui, edit_ui, reply_ui


def register_start_and_router_handlers(app: Client, ctx: AppContext) -> None:
    """Register /start, /cancel, home/noop callbacks, and stateful message router."""

    @app.on_message(filters.private & filters.command("start"), group=0)
    async def cmd_start(_client: Client, message: Message) -> None:
        uid = await require_admin_message(ctx, message)
        if uid is None:
            return
        await ctx.state.clear(uid)
        text, markup = start_menu()
        await reply_ui(message, text, reply_markup=markup)

    @app.on_message(filters.private & filters.command("cancel"), group=0)
    async def cmd_cancel(_client: Client, message: Message) -> None:
        uid = await require_admin_message(ctx, message)
        if uid is None:
            return
        await ctx.state.clear(uid)
        text, markup = start_menu()
        await reply_ui(message, f"Operation cancelled.\n\n{text}", reply_markup=markup)

    @app.on_message(filters.private & filters.command("stop"), group=0)
    async def cmd_stop(_client: Client, message: Message) -> None:
        uid = await require_admin_message(ctx, message)
        if uid is None:
            return
        await handle_stop_channels(ctx, message, uid)

    @app.on_callback_query(filters.regex(r"^m:home$"))
    async def cb_home(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.clear(uid)
        text, markup = start_menu()
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^flow:x$"))
    async def cb_flow_cancel(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.clear(uid)
        text, markup = start_menu()
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Cancelled.")

    @app.on_callback_query(filters.regex(r"^noop$"))
    async def cb_noop(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await answer_ui(query)

    # Check admin status on EVERY private message (even when idle) and route active flows.
    @app.on_message(
        filters.private
        & ~filters.command(["start", "cancel", "stop", "forward", "delete", "login", "logout", "approveonly", "logs"]),
        group=1,
    )
    async def on_private_input(_client: Client, message: Message) -> None:
        uid = await require_admin_message(ctx, message)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None:
            return

        if state.flow == "ADD_CHANNELS":
            await handle_channel_collection_input(ctx, message, uid, state)
        elif state.flow == "EDIT_CAPTION":
            await handle_caption_input(ctx, message, uid)
        elif state.flow == "ADD_BOT_TOKEN":
            await handle_bot_token_input(ctx, message, uid)
        elif state.flow == "ADD_ADMIN_ID":
            await handle_admin_id_input(ctx, message, uid, state)
        elif state.flow in ("SETUP_PHONE", "SETUP_CODE", "SETUP_2FA", "LOGIN_PHONE", "LOGIN_CODE", "LOGIN_2FA"):
            await handle_setup_input(ctx, message, uid, state)
        elif state.flow == "CFGW_COLLECT":
            await handle_config_workers_input(ctx, message, uid, state)
        elif state.flow in ("ADD_ACCOUNT_PHONE", "ADD_ACCOUNT_OTP", "ADD_ACCOUNT_2FA"):
            await handle_account_input(ctx, message, uid, state)
        elif state.flow in ("FORWARD_FIRST_LINK", "FORWARD_LAST_LINK"):
            await handle_forward_link_input(ctx, message, uid, state)
        elif state.flow in ("DEL_FIRST_MSG", "DEL_LAST_MSG"):
            await handle_delete_input(ctx, message, uid, state)
