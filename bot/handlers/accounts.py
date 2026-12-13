"""Backup user account login (phone -> OTP -> optional 2FA) and account menu handlers."""

from __future__ import annotations

import re
import time

from pyrogram import Client, errors, filters
from pyrogram.enums import ButtonStyle
from pyrogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from bot.app import AppContext
from bot.handlers.common import require_admin_callback
from bot.state import UserFlowState
from bot.ui.buttons import btn
from bot.ui.menus import account_detail_menu, accounts_menu, cancel_flow_menu
from bot.ui.sender import answer_ui, edit_ui, reply_ui
from bot.utils.flood import format_rpc_error, with_flood_wait
from bot.utils.fonts import esc


async def _show_accounts(ctx: AppContext, query: CallbackQuery) -> None:
    accounts = await ctx.db.list_accounts()
    pending = await ctx.db.count_pending_channel_queue()
    text, markup = accounts_menu(accounts, pending_queue=pending)
    await edit_ui(query, text, reply_markup=markup)


async def handle_account_input(
    ctx: AppContext,
    message: Message,
    uid: int,
    state: UserFlowState,
) -> None:
    """Process phone, OTP, and 2FA inputs for adding a backup user account."""
    if state.flow == "ADD_ACCOUNT_PHONE":
        phone = (message.text or "").strip()
        if not re.match(r"^\+?\d{6,16}$", phone.replace(" ", "").replace("-", "")):
            await reply_ui(
                message,
                "Invalid phone number. Send international format like <code>+1234567890</code> or /cancel.",
            )
            return
        tmp = Client(
            name=f"login_{uid}_{int(time.time())}",
            api_id=ctx.config.api_id,
            api_hash=ctx.config.api_hash,
            in_memory=True,
            no_updates=True,
            sleep_threshold=0,
        )
        try:
            await tmp.connect()
            sent_code = await with_flood_wait(lambda: tmp.send_code(phone))
        except Exception as exc:
            try:
                await tmp.disconnect()
            except Exception:
                pass
            await reply_ui(message, f"Failed sending OTP code: {esc(format_rpc_error(exc))}")
            return

        await ctx.state.set(
            uid,
            "ADD_ACCOUNT_OTP",
            data={"phone": phone, "phone_code_hash": sent_code.phone_code_hash},
            temp_client=tmp,
        )
        _, markup = cancel_flow_menu("")
        await reply_ui(
            message,
            "<b>Enter OTP Code</b>\n\n"
            "Send the verification code you received (you may space the digits like "
            "<code>1 2 3 4 5</code> so Telegram does not invalidate it).",
            reply_markup=markup,
        )
        return

    if state.flow == "ADD_ACCOUNT_OTP":
        tmp = state.temp_client
        if tmp is None:
            await ctx.state.clear(uid)
            await reply_ui(message, "Login session expired. Start again from Accounts.")
            return
        code = re.sub(r"\D", "", message.text or "")
        if not code:
            await reply_ui(message, "Please send numeric OTP digits or /cancel.")
            return
        phone = state.data["phone"]
        phone_code_hash = state.data["phone_code_hash"]
        try:
            await with_flood_wait(lambda: tmp.sign_in(phone, phone_code_hash, code))
        except errors.SessionPasswordNeeded:
            await ctx.state.set(
                uid,
                "ADD_ACCOUNT_2FA",
                data=state.data,
                temp_client=tmp,
            )
            _, markup = cancel_flow_menu("")
            await reply_ui(
                message,
                "<b>2FA Enabled</b>\n\n"
                "Send your Two-Step Verification password. "
                "Your message will be deleted immediately and never stored.",
                reply_markup=markup,
            )
            return
        except (errors.PhoneCodeInvalid, errors.PhoneCodeExpired) as exc:
            await reply_ui(message, f"OTP error: {esc(format_rpc_error(exc))}. Try again or /cancel.")
            return
        except Exception as exc:
            await ctx.state.clear(uid)
            await reply_ui(message, f"Login failed: {esc(format_rpc_error(exc))}")
            return

        await _finalize_account_login(ctx, message, uid, tmp)
        return

    if state.flow == "ADD_ACCOUNT_2FA":
        tmp = state.temp_client
        password = message.text or ""
        try:
            await message.delete()
        except Exception:
            pass

        if tmp is None:
            password = ""
            await ctx.state.clear(uid)
            await reply_ui(message, "Login session expired. Start again from Accounts.")
            return

        try:
            await with_flood_wait(lambda: tmp.check_password(password))
        except errors.PasswordHashInvalid:
            password = ""
            await reply_ui(message, "Incorrect 2FA password. Try again or /cancel.")
            return
        except Exception as exc:
            password = ""
            await ctx.state.clear(uid)
            await reply_ui(message, f"2FA verification failed: {esc(format_rpc_error(exc))}")
            return
        finally:
            # Never store or retain the 2FA password anywhere
            password = ""

        await _finalize_account_login(ctx, message, uid, tmp)


async def _finalize_account_login(
    ctx: AppContext,
    message: Message,
    uid: int,
    tmp: Client,
) -> None:
    try:
        session_str = await tmp.export_session_string()
        me = await with_flood_wait(tmp.get_me)
    finally:
        # Clear state (disconnects tmp) without deleting session_str
        await ctx.state.clear(uid)

    account_id = int(me.id)
    name = " ".join(p for p in [me.first_name, me.last_name] if p).strip() or f"User {account_id}"
    session_enc = ctx.cipher.encrypt(session_str)

    await ctx.db.upsert_account(
        user_id=account_id,
        name=name,
        session_enc=session_enc,
        username=me.username,
    )
    await ctx.user_sessions.add_session(account_id, session_str)
    channels = await ctx.db.list_channels()
    if channels:
        await ctx.promoter.promote_all_bots_in_channels(
            [int(c["channel_id"]) for c in channels],
            skip_already_promoted=True,
        )
    queued = await ctx.queue_service.enqueue_for_account(account_id)

    markup = InlineKeyboardMarkup(
        [
            [
                btn("Accounts", "m:acc", style=ButtonStyle.PRIMARY),
                btn("Home", "m:home"),
            ]
        ]
    )
    await reply_ui(
        message,
        f"<b>Backup Account Added</b>\n\n"
        f"Account: <b>{esc(name)}</b> (<code>{account_id}</code>)\n"
        f"Clone channels queued: <code>{queued}</code>",
        reply_markup=markup,
    )


def register_account_handlers(app: Client, ctx: AppContext) -> None:
    """Register backup accounts menu callbacks."""

    @app.on_callback_query(filters.regex(r"^m:acc$"))
    async def cb_accounts(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await _show_accounts(ctx, query)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^acc:v:(\d+)$"))
    async def cb_account_detail(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        acc_id = int(query.matches[0].group(1))
        acc = await ctx.db.get_account(acc_id)
        if acc is None:
            await answer_ui(query, "Account not found.", show_alert=True)
            await _show_accounts(ctx, query)
            return
        channels = await ctx.db.list_channels()
        clone_count = sum(1 for c in channels if str(acc_id) in (c.get("clones") or {}))
        text, markup = account_detail_menu(acc, clone_count)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^acc:add$"))
    async def cb_account_add(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.set(uid, "ADD_ACCOUNT_PHONE")
        text, markup = cancel_flow_menu(
            "<b>Add Backup Account</b>\n\n"
            "Send the account phone number in international format "
            "(e.g. <code>+1234567890</code>)."
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)
