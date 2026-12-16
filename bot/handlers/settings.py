"""Settings, custom caption, auto-pin toggle, and worker bot management handlers."""

from __future__ import annotations

from pyrogram import Client, filters
from pyrogram.enums import ButtonStyle
from pyrogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from bot.app import AppContext
from bot.handlers.common import require_admin_callback
from bot.ui.buttons import btn
from bot.ui.menus import (
    bot_delete_confirm_menu,
    bot_detail_keyboard,
    bot_detail_menu,
    bots_menu,
    cancel_flow_menu,
    caption_menu,
    settings_keyboard,
    settings_menu,
)
from bot.ui.sender import answer_ui, edit_markup_ui, edit_ui, reply_ui
from bot.utils.flood import format_rpc_error, with_flood_wait
from bot.utils.fonts import esc


async def handle_caption_input(ctx: AppContext, message: Message, uid: int) -> None:
    """Save a newly entered custom caption."""
    text_obj = message.text or message.caption
    if not text_obj:
        await reply_ui(message, "Please send text for the custom caption or /cancel.")
        return

    # Preserve rich formatting as HTML if entities exist
    caption_val = getattr(text_obj, "html", None) if getattr(message, "entities", None) else str(text_obj)
    if not caption_val:
        caption_val = str(text_obj)

    await ctx.db.set_caption(caption_val)
    await ctx.state.clear(uid)

    text, markup = caption_menu(caption_val)
    await reply_ui(message, text, reply_markup=markup)


async def handle_bot_token_input(ctx: AppContext, message: Message, uid: int) -> None:
    """Validate bot token via getMe, encrypt and store, promote everywhere, reply, delete token msg."""
    token = (message.text or "").strip()
    if ":" not in token:
        try:
            await message.delete()
        except Exception:
            pass
        await reply_ui(message, "Invalid bot token format. Send a valid BotFather token or /cancel.")
        return

    tmp = Client(
        name=f"validate_bot_{uid}",
        api_id=ctx.config.api_id,
        api_hash=ctx.config.api_hash,
        bot_token=token,
        in_memory=True,
        no_updates=True,
        sleep_threshold=0,
    )
    try:
        await with_flood_wait(tmp.start)
        me = await with_flood_wait(tmp.get_me)
        if not getattr(me, "is_bot", False):
            await reply_ui(message, "That token does not belong to a bot account.")
            return

        bot_id = int(me.id)
        manager_me = await with_flood_wait(ctx.manager.get_me)
        if bot_id == int(manager_me.id):
            await reply_ui(message, "Manager bot cannot be registered as a worker bot.")
            return

        bot_name = me.first_name or f"Bot {bot_id}"
        token_enc = ctx.cipher.encrypt(token)
        bot_doc = await ctx.db.upsert_bot(
            bot_id=bot_id,
            username=me.username,
            name=bot_name,
            token_enc=token_enc,
            role="worker",
            enabled=True,
        )
        await ctx.state.clear(uid)
    except Exception as exc:
        await reply_ui(message, f"Invalid or unreachable bot token: {esc(format_rpc_error(exc))}")
        return
    finally:
        try:
            await tmp.stop()
        except Exception:
            pass

    try:
        await ctx.worker_pool.add_worker(int(bot_doc["bot_id"]), token)
        async with ctx.promotion_guard():
            promoted_ok, promoted_total = await ctx.promoter.promote_bot_everywhere(bot_doc)
        uname_str = f" (@{bot_doc['username']})" if bot_doc.get("username") else ""
        if promoted_total > 0 and ctx.user_sessions.get_owner_session() is None:
            promo_note = "\nWorker promotions skipped: Run Setup first."
        elif promoted_total > 0:
            promo_note = f"\nPromoted in <code>{promoted_ok}/{promoted_total}</code> saved destination(s)."
        else:
            promo_note = ""
        markup = InlineKeyboardMarkup(
            [
                [
                    btn("Bots", "st:bots", style=ButtonStyle.PRIMARY),
                    btn("Settings", "m:set"),
                ]
            ]
        )
        await reply_ui(
            message,
            f"<b>Bot added</b>\n\n{esc(bot_doc['name'])}{uname_str}{promo_note}",
            reply_markup=markup,
        )
    finally:
        token = ""
        try:
            await message.delete()
        except Exception:
            pass


def register_settings_handlers(app: Client, ctx: AppContext) -> None:
    """Register Settings, Caption, Auto-pin, and Worker Bot callbacks."""

    @app.on_callback_query(filters.regex(r"^m:set$"))
    async def cb_settings(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        settings = await ctx.db.get_settings()
        text, markup = settings_menu(settings)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^st:pin$"))
    async def cb_toggle_auto_pin(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        new_pin = await ctx.db.toggle_auto_pin()
        markup = settings_keyboard({"auto_pin": new_pin})
        await edit_markup_ui(query, markup)
        await answer_ui(query, f"Auto-pin text: {'ON' if new_pin else 'OFF'}")

    @app.on_callback_query(filters.regex(r"^st:cap$"))
    async def cb_caption_menu(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        settings = await ctx.db.get_settings()
        text, markup = caption_menu(settings.get("caption"))
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^st:cap:ed$"))
    async def cb_caption_edit(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.set(uid, "EDIT_CAPTION")
        text, markup = cancel_flow_menu(
            "<b>Edit Caption</b>\n\n"
            "Send the new custom caption text to apply to copied media messages."
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^st:cap:cl$"))
    async def cb_caption_clear(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.db.set_caption(None)
        text, markup = caption_menu(None)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Caption cleared.")

    @app.on_callback_query(filters.regex(r"^st:bots$"))
    async def cb_bots_list(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        bots = await ctx.db.list_bots()
        text, markup = bots_menu(bots)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^bt:add$"))
    async def cb_bot_add(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.set(uid, "ADD_BOT_TOKEN")
        text, markup = cancel_flow_menu(
            "<b>Add Worker Bot</b>\n\n"
            "Send the worker bot token from @BotFather. "
            "Your token message will be deleted after validation."
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^bt:v:(\d+)$"))
    async def cb_bot_detail(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        bid = int(query.matches[0].group(1))
        bot_doc = await ctx.db.get_bot(bid)
        if bot_doc is None:
            await answer_ui(query, "Bot not found.", show_alert=True)
            bots = await ctx.db.list_bots()
            text, markup = bots_menu(bots)
            await edit_ui(query, text, reply_markup=markup)
            return
        text, markup = bot_detail_menu(bot_doc)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^bt:tg:(\d+)$"))
    async def cb_bot_toggle(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        bid = int(query.matches[0].group(1))
        new_state = await ctx.db.toggle_bot_enabled(bid)
        if new_state is None:
            await answer_ui(query, "Bot not found.", show_alert=True)
            return
        markup = bot_detail_keyboard({"bot_id": bid, "enabled": new_state})
        await edit_markup_ui(query, markup)
        await answer_ui(query, "Enabled" if new_state else "Disabled")

    @app.on_callback_query(filters.regex(r"^bt:dl:(\d+)$"))
    async def cb_bot_delete_ask(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        bid = int(query.matches[0].group(1))
        if await ctx.db.is_bot_used_by_running_job(bid):
            await answer_ui(
                query,
                "Cannot delete bot while a running job uses it.",
                show_alert=True,
            )
            return
        bot_doc = await ctx.db.get_bot(bid)
        if bot_doc is None:
            await answer_ui(query, "Bot not found.", show_alert=True)
            return
        text, markup = bot_delete_confirm_menu(bot_doc)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^bt:dlc:(\d+)$"))
    async def cb_bot_delete_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        bid = int(query.matches[0].group(1))
        if await ctx.db.is_bot_used_by_running_job(bid):
            await answer_ui(
                query,
                "Cannot delete bot while a running job uses it.",
                show_alert=True,
            )
            return
        bot_doc = await ctx.db.get_bot(bid)
        if bot_doc is None:
            await answer_ui(query, "Bot already removed.", show_alert=True)
            bots = await ctx.db.list_bots()
            text, markup = bots_menu(bots)
            await edit_ui(query, text, reply_markup=markup)
            return

        await ctx.worker_pool.remove_worker(bid)
        async with ctx.promotion_guard():
            revoked_ok, _ = await ctx.promoter.revoke_bot_everywhere(bot_doc)
        await ctx.db.delete_bot(bid)

        bots = await ctx.db.list_bots()
        text, markup = bots_menu(bots)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, f"Bot deleted (admin revoked in {revoked_ok} channels).")
