"""Standalone /delete command and Start menu [Delete] range deletion handlers (Change 3)."""

from __future__ import annotations

import asyncio
from typing import Any

from pyrogram import Client, filters
from pyrogram.types import CallbackQuery, Message

from bot.app import AppContext
from bot.handlers.common import require_admin_callback, require_admin_message
from bot.state import UserFlowState
from bot.ui.menus import (
    cancel_flow_menu,
    delete_progress_cancel_markup,
    delete_range_confirm_menu,
    delete_sender_menu,
    delete_userbots_menu,
    start_menu,
)
from bot.ui.sender import answer_ui, edit_ui, reply_ui
from bot.utils.fonts import esc
from bot.utils.links import extract_forwarded_message_ref, parse_message_link

# Maps (chat_id, progress_message_id) -> client_key so `del_cancel` stops live progress cleanly
_ACTIVE_DELETE_MESSAGES: dict[tuple[int, int], str] = {}
_DELETE_TASKS: dict[str, asyncio.Task[None]] = {}


def _extract_chat_ref_and_id(message: Message) -> tuple[int | str, int, str] | None:
    """Parse either a Telegram post link OR a forwarded channel/group message."""
    fwd = extract_forwarded_message_ref(message)
    if fwd is not None:
        cid, title, mid = fwd
        return cid, mid, title

    text = (message.text or "").strip()
    if not text:
        return None
    parsed = parse_message_link(text)
    return parsed.chat_ref, parsed.message_id, str(parsed.chat_ref)


async def handle_delete_input(
    ctx: AppContext,
    message: Message,
    uid: int,
    state: UserFlowState,
) -> None:
    """Process FIRST and LAST message link / forwarded post inputs for standalone /delete."""
    try:
        extracted = _extract_chat_ref_and_id(message)
    except ValueError as exc:
        await reply_ui(message, esc(str(exc)))
        return

    if extracted is None:
        await reply_ui(
            message,
            "Please send a valid message link or forward a message from the target channel or group.",
        )
        return

    chat_ref, msg_id, _label = extracted
    sender = str(state.data.get("sender") or "bots")
    acc_id = state.data.get("account_id")

    if state.flow == "DEL_FIRST_MSG":
        try:
            resolved_cid, resolved_title = await ctx.standalone_delete.resolve_chat(
                chat_ref,
                sender=sender,
                account_id=acc_id,
            )
        except ValueError as exc:
            await reply_ui(message, esc(str(exc)))
            return

        state.data["chat_id"] = resolved_cid
        state.data["chat_title"] = resolved_title
        state.data["first_id"] = msg_id
        state.flow = "DEL_LAST_MSG"
        _, markup = cancel_flow_menu("")
        await reply_ui(
            message,
            f"First message: <code>{msg_id}</code> in <b>{esc(resolved_title)}</b>\n\n"
            "Now send the <b>LAST</b> message link or forward a post from the same chat.",
            reply_markup=markup,
        )
        return

    if state.flow == "DEL_LAST_MSG":
        first_cid = int(state.data["chat_id"])
        chat_title = str(state.data["chat_title"])
        first_id = int(state.data["first_id"])

        try:
            second_cid, _ = await ctx.standalone_delete.resolve_chat(
                chat_ref,
                sender=sender,
                account_id=acc_id,
            )
        except ValueError as exc:
            await reply_ui(message, esc(str(exc)))
            return

        if second_cid != first_cid:
            await reply_ui(
                message,
                "First and last messages belong to different chats! "
                "Please send a message link or forwarded post from the same chat.",
            )
            return

        low, high = min(first_id, msg_id), max(first_id, msg_id)
        authorized = await ctx.standalone_delete.get_authorized_clients(
            first_cid,
            sender=sender,
            account_id=acc_id,
        )
        if not authorized:
            await ctx.state.clear(uid)
            sender_word = "userbot account" if sender == "userbot" else "enabled worker bot"
            await reply_ui(
                message,
                f"Cannot delete: no {sender_word} is admin with delete rights in {esc(chat_title)}.\n"
                "Use Settings > Config Workers (or make the userbot account admin), then try again.",
            )
            return

        count = high - low + 1
        state.flow = "DEL_CONFIRM"
        state.data["low_id"] = low
        state.data["high_id"] = high
        state.data["count"] = count
        text, markup = delete_range_confirm_menu(chat_title, low, high, count)
        await reply_ui(message, text, reply_markup=markup)


def register_standalone_delete_handlers(app: Client, ctx: AppContext) -> None:
    """Register /delete command and Start menu [Delete] flow callbacks."""

    @app.on_message(filters.private & filters.command("delete"), group=0)
    async def cmd_delete(_client: Client, message: Message) -> None:
        uid = await require_admin_message(ctx, message)
        if uid is None:
            return
        await ctx.state.set(uid, "DEL_SELECT_SENDER")
        text, markup = delete_sender_menu()
        await reply_ui(message, text, reply_markup=markup)

    @app.on_callback_query(filters.regex(r"^del_start$"))
    async def cb_del_start(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.set(uid, "DEL_SELECT_SENDER")
        text, markup = delete_sender_menu()
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^del_sender:(bots|userbot)$"))
    async def cb_del_sender(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        sender = query.matches[0].group(1)
        if sender == "userbot":
            userbots = await ctx.db.list_userbot_accounts()
            if not userbots:
                await answer_ui(query, "No userbot logged in. Use /login or Settings > Userbots.", show_alert=True)
                return
            await ctx.state.set(uid, "DEL_SELECT_USERBOT", data={"sender": "userbot"})
            text, markup = delete_userbots_menu(userbots)
            await edit_ui(query, text, reply_markup=markup)
            await answer_ui(query)
            return

        enabled_bots = [
            b for b in await ctx.db.list_bots(enabled_only=True)
            if ctx.worker_pool.get_client(int(b["bot_id"])) is not None
        ]
        if not enabled_bots:
            await answer_ui(query, "No enabled worker bots available.", show_alert=True)
            return
        c_key = ctx.standalone_delete.client_key("bots", None)
        if ctx.standalone_delete.is_client_busy(c_key):
            await answer_ui(query, "A delete job with Bots is already running.", show_alert=True)
            return

        await ctx.state.set(uid, "DEL_FIRST_MSG", data={"sender": "bots", "account_id": None, "account_name": ""})
        _, markup = cancel_flow_menu("")
        await edit_ui(
            query,
            "<b>Delete Messages (Bots)</b>\n\n"
            "Send the <b>FIRST</b> message link or forward the first message from the channel or group.",
            reply_markup=markup,
        )
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^del_acc:(-?\d+)$"))
    async def cb_del_pick_account(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        acc_id = int(query.matches[0].group(1))
        acc = await ctx.db.get_account(acc_id)
        if acc is None or acc.get("role") not in ("userbot", "main"):
            await answer_ui(query, "Userbot account not found.", show_alert=True)
            return
        if ctx.user_sessions.get_session(acc_id) is None:
            try:
                sess_str = ctx.cipher.decrypt(acc["session_enc"])
                await ctx.user_sessions.add_session(acc_id, sess_str)
            except Exception:
                await answer_ui(query, "Userbot session is invalid or offline.", show_alert=True)
                return

        c_key = ctx.standalone_delete.client_key("userbot", acc_id)
        if ctx.standalone_delete.is_client_busy(c_key):
            await answer_ui(query, "A delete job is already running for this userbot.", show_alert=True)
            return

        acc_name = str(acc.get("name") or acc_id)
        await ctx.state.set(
            uid,
            "DEL_FIRST_MSG",
            data={"sender": "userbot", "account_id": acc_id, "account_name": acc_name},
        )
        _, markup = cancel_flow_menu("")
        await edit_ui(
            query,
            f"<b>Delete Messages (Userbot: {esc(acc_name)})</b>\n\n"
            "Send the <b>FIRST</b> message link or forward the first message from the channel or group.",
            reply_markup=markup,
        )
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^del_yes$"))
    async def cb_del_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or state.flow != "DEL_CONFIRM":
            await answer_ui(query, "Delete wizard expired.", show_alert=True)
            return

        data = dict(state.data)
        sender = str(data.get("sender") or "bots")
        acc_id = data.get("account_id")
        c_key = ctx.standalone_delete.client_key(sender, acc_id)
        if ctx.standalone_delete.is_client_busy(c_key):
            await answer_ui(query, "A delete job is already running for this sender.", show_alert=True)
            return

        chat_id = int(data["chat_id"])
        chat_title = str(data["chat_title"])
        low = int(data["low_id"])
        high = int(data["high_id"])
        count = int(data["count"])

        authorized = await ctx.standalone_delete.get_authorized_clients(
            chat_id,
            sender=sender,
            account_id=acc_id,
        )
        if not authorized:
            await ctx.state.clear(uid)
            sender_word = "userbot account" if sender == "userbot" else "enabled worker bot"
            msg = (
                f"Cannot delete: no {sender_word} is admin with delete rights in {esc(chat_title)}.\n"
                "Use Settings > Config Workers (or make the userbot account admin), then try again."
            )
            await answer_ui(query, msg[:200], show_alert=True)
            await edit_ui(query, msg)
            return

        await ctx.state.clear(uid)
        actor = await ctx.db.get_admin(uid)
        actor_name = (actor.get("name") or "").strip() if actor else ""
        actor_label = f"{actor_name} ({uid})" if actor_name else str(uid)
        acc_name = str(data.get("account_name") or "")
        sender_label = f"Userbot {acc_name}" if (sender == "userbot" and acc_name) else ("Userbot" if sender == "userbot" else "Bots")

        cancel_markup = delete_progress_cancel_markup()
        await answer_ui(query, "Starting deletion...")
        edited = await edit_ui(
            query,
            f"<b>Deleting Messages</b>\n\nChat: <b>{esc(chat_title)}</b>\nProgress: <code>0 / {count}</code> (0%)",
            reply_markup=cancel_markup,
        )
        msg_obj = edited if hasattr(edited, "edit_text") else query.message
        msg_coord = (int(query.message.chat.id), int(query.message.id))
        _ACTIVE_DELETE_MESSAGES[msg_coord] = c_key

        async def _run() -> None:
            try:
                res = await ctx.standalone_delete.execute_delete_range(
                    chat_id=chat_id,
                    chat_title=chat_title,
                    first_id=low,
                    last_id=high,
                    sender=sender,
                    account_id=acc_id,
                    progress_message=msg_obj,
                    cancel_markup=cancel_markup,
                    actor_label=actor_label,
                    sender_label=sender_label,
                )
                reason_suffix = f" ({esc(res.error_reason)})" if res.error_reason else ""
                prefix = "Deletion Cancelled\n\n" if res.cancelled else "<b>Deletion Complete</b>\n\n"
                await edit_ui(
                    msg_obj,
                    f"{prefix}Deleted <code>{res.deleted}</code> of <code>{res.total}</code>, "
                    f"<code>{res.failed}</code> failed{reason_suffix}",
                )
            finally:
                _ACTIVE_DELETE_MESSAGES.pop(msg_coord, None)
                _DELETE_TASKS.pop(c_key, None)

        _DELETE_TASKS[c_key] = asyncio.create_task(_run(), name=f"standalone_del_{c_key}")

    @app.on_callback_query(filters.regex(r"^del_cancel$"))
    async def cb_del_cancel(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return

        msg_coord = (int(query.message.chat.id), int(query.message.id))
        c_key = _ACTIVE_DELETE_MESSAGES.get(msg_coord)
        if c_key is not None and ctx.standalone_delete.request_cancel(c_key):
            await answer_ui(query, "Stopping delete after current batch...")
            return

        await ctx.state.clear(uid)
        text, markup = start_menu()
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Delete cancelled.")
