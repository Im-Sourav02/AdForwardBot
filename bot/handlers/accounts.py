"""Backup user account login (phone -> OTP -> optional 2FA) and account menu handlers."""

from __future__ import annotations

import asyncio
import re
import time
from datetime import timezone
from typing import Any

from pyrogram import Client, errors, filters
from pyrogram.enums import ButtonStyle
from pyrogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from bot.app import AppContext
from bot.db import utcnow
from bot.handlers.common import require_admin_callback
from bot.services.forwarder import format_duration
from bot.state import UserFlowState
from bot.ui.buttons import btn
from bot.ui.menus import (
    account_remove_confirm_menu,
    account_status_menu,
    accounts_menu,
    cancel_flow_menu,
)
from bot.ui.sender import answer_ui, edit_ui, reply_ui
from bot.utils.flood import format_rpc_error, with_flood_wait
from bot.utils.fonts import esc, small_caps


async def _show_accounts(ctx: AppContext, query: CallbackQuery) -> None:
    accounts = await ctx.db.list_accounts()
    pending = await ctx.db.count_pending_channel_queue()
    text, markup = accounts_menu(accounts, pending_queue=pending)
    await edit_ui(query, text, reply_markup=markup)


def _format_last_activity(acc: dict[str, Any]) -> str:
    ts = acc.get("last_activity_at") or acc.get("updated_at")
    if ts is None:
        return "Never"
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    diff = max(0, int((utcnow() - ts).total_seconds()))
    if diff < 3:
        return "Just now"
    return f"{format_duration(diff)} ago"


async def _build_account_status_view(
    ctx: AppContext,
    acc_id: int,
) -> tuple[str, InlineKeyboardMarkup] | None:
    acc = await ctx.db.get_account(acc_id)
    if acc is None:
        return None

    channels = await ctx.db.list_channels()
    clone_links = await ctx.db.list_clone_links(account_id=acc_id)
    clone_count = max(
        sum(1 for cl in clone_links if cl.get("state") != "unlinked"),
        sum(1 for c in channels if str(acc_id) in (c.get("clones") or {})),
    )
    blocked_reasons = [
        str((c.get("mirror_blocked") or {}).get(str(acc_id)))
        for c in channels
        if str(acc_id) in (c.get("mirror_blocked") or {})
    ]

    cq_task = await ctx.db.get_account_task(acc_id, "create_channels")
    mq_task = await ctx.db.get_account_task(acc_id, "mirror")
    done_c, total_c = await ctx.db.count_account_channel_queue(acc_id)
    mq_prog = await ctx.db.count_account_mirror_progress(acc_id)
    runtime_task = ctx.queue_service.get_runtime_task(acc_id)

    # Also inspect active clone_links catch-up/error progress
    cl_catching = [cl for cl in clone_links if cl.get("state") == "catching_up"]
    cl_errors = [cl for cl in clone_links if cl.get("state") == "error" and cl.get("error_reason")]

    is_paused = bool(acc.get("paused", False))
    cq_state = (cq_task.get("state") if cq_task else None) or "idle"
    mq_state = (mq_task.get("state") if mq_task else None) or "idle"
    cq_err = cq_task.get("error_text") if (cq_task and cq_state == "error") else None
    mq_err = mq_task.get("error_text") if (mq_task and mq_state == "error") else None
    cl_err_txt = str(cl_errors[0]["error_reason"]) if cl_errors else None
    blocked_reason = blocked_reasons[0] if blocked_reasons else mq_prog.get("blocked_reason")
    disable_resume = bool(cq_task and cq_state == "error" and not cq_task.get("resumable", True))

    error_text = cq_err or mq_err or blocked_reason or cl_err_txt

    if is_paused:
        state_label = "Paused"
    elif cq_err or mq_err or blocked_reason or cl_err_txt:
        state_label = "Error"
    elif (
        (runtime_task is not None and not runtime_task.done())
        or cq_state == "running"
        or mq_prog["has_active"]
        or bool(cl_catching)
    ):
        state_label = "Running"
    else:
        state_label = "Idle"

    now_parts: list[str] = []
    if is_paused:
        now_parts.append("Paused")
    else:
        cq_now = (cq_task.get("now_text") or "") if cq_task else ""
        if cq_now.startswith(
            (
                "Waiting",
                "Searching for existing channel:",
                "Connected existing:",
                "Creating:",
            )
        ):
            now_parts.append(cq_now)
        elif cq_state == "running" or (done_c < total_c and runtime_task is not None):
            cur_ch = (cq_task.get("current_channel") or "") if cq_task else ""
            suffix = f" (current: {cur_ch})" if cur_ch else ""
            now_parts.append(f"Creating channels: {done_c}/{total_c} created{suffix}")
        elif cq_err:
            now_parts.append(cq_err)

        if cl_catching:
            c0 = cl_catching[0]
            m_ch = c0.get("clone_title") or str(c0["clone_channel_id"])
            c_cur = int(c0.get("cursor_main_id") or 0)
            c_head = int(c0.get("head_main_id") or 0)
            now_parts.append(f"Mirroring via workers to {m_ch}: {c_cur}/{c_head}")
        elif mq_prog["has_active"]:
            m_ch = mq_prog.get("current_channel") or "clone"
            now_parts.append(
                f"Mirroring via workers to {m_ch}: {mq_prog['done_msgs']}/{mq_prog['total_msgs']}"
            )
        elif mq_err and mq_err not in now_parts:
            now_parts.append(mq_err)
        elif blocked_reason and blocked_reason not in now_parts:
            now_parts.append(blocked_reason)
        elif cl_err_txt and cl_err_txt not in now_parts:
            now_parts.append(cl_err_txt)

    now_line = "; ".join(now_parts) if now_parts else "Idle: all caught up"
    bots_in_use_text: str | None = None
    if hasattr(ctx.engine, "get_bots_in_use"):
        in_use, healthy_total = await ctx.engine.get_bots_in_use(account_id=acc_id)
        bots_in_use_text = f"{in_use}/{healthy_total}"

    return account_status_menu(
        acc,
        state_label=state_label,
        now_line=now_line,
        last_activity=_format_last_activity(acc),
        clone_count=clone_count,
        error_text=error_text,
        disable_resume=disable_resume,
        bots_in_use_text=bots_in_use_text,
    )


async def _account_status_refresh_loop(
    ctx: AppContext,
    admin_uid: int,
    query: CallbackQuery,
    acc_id: int,
    initial_rendered: str,
) -> None:
    """Refresh opened Account Status screen every 5s (only if changed), max 10 minutes."""
    interval = max(1.0, float(ctx.config.account_status_refresh_seconds))
    timeout_s = max(interval, float(ctx.config.account_status_timeout_seconds))
    started = time.monotonic()
    last_rendered = initial_rendered
    try:
        while time.monotonic() - started < timeout_s:
            await asyncio.sleep(interval)
            snap = await _build_account_status_view(ctx, acc_id)
            if snap is None:
                return
            text, markup = snap
            cur_key = small_caps(text) + "|" + "|".join(
                f"{b.text}:{b.callback_data}"
                for row in markup.inline_keyboard
                for b in row
            )
            if cur_key != last_rendered:
                try:
                    await edit_ui(query, text, reply_markup=markup)
                    last_rendered = cur_key
                except Exception:
                    return
    except asyncio.CancelledError:
        return


async def _show_account_status_and_watch(
    ctx: AppContext,
    uid: int,
    query: CallbackQuery,
    acc_id: int,
) -> None:
    snap = await _build_account_status_view(ctx, acc_id)
    if snap is None:
        await answer_ui(query, "Account not found.", show_alert=True)
        await _show_accounts(ctx, query)
        return
    text, markup = snap
    await edit_ui(query, text, reply_markup=markup)
    initial_key = small_caps(text) + "|" + "|".join(
        f"{b.text}:{b.callback_data}"
        for row in markup.inline_keyboard
        for b in row
    )
    watcher = asyncio.create_task(
        _account_status_refresh_loop(ctx, uid, query, acc_id, initial_key),
        name=f"acc_status_watch_{uid}_{acc_id}",
    )
    ctx.register_account_status_watch(uid, watcher)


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
    await ctx.db.set_account_last_activity(account_id)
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

    @app.on_callback_query(filters.regex(r"^acc:(?:v:)?(\d+)$"))
    async def cb_account_detail(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        acc_id = int(query.matches[0].group(1))
        await _show_account_status_and_watch(ctx, uid, query, acc_id)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^acc_pause:(\d+)$"))
    async def cb_account_pause(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        acc_id = int(query.matches[0].group(1))
        acc = await ctx.queue_service.pause_account(acc_id)
        if acc is None:
            await answer_ui(query, "Account not found.", show_alert=True)
            await _show_accounts(ctx, query)
            return
        await answer_ui(query, "Account paused.")
        await _show_account_status_and_watch(ctx, uid, query, acc_id)

    @app.on_callback_query(filters.regex(r"^acc_resume:(\d+)$"))
    async def cb_account_resume(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        acc_id = int(query.matches[0].group(1))
        ok, msg = await ctx.queue_service.resume_account(acc_id)
        await answer_ui(query, msg, show_alert=not ok)
        await _show_account_status_and_watch(ctx, uid, query, acc_id)

    @app.on_callback_query(filters.regex(r"^acc_rm:(\d+)$"))
    async def cb_account_remove_ask(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        acc_id = int(query.matches[0].group(1))
        acc = await ctx.db.get_account(acc_id)
        if acc is None:
            await answer_ui(query, "Account not found.", show_alert=True)
            await _show_accounts(ctx, query)
            return
        text, markup = account_remove_confirm_menu(acc)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^acc_rm_yes:(\d+)$"))
    async def cb_account_remove_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        acc_id = int(query.matches[0].group(1))
        await answer_ui(query, "Removing account...")
        await ctx.queue_service.remove_account(acc_id)
        await _show_accounts(ctx, query)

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
