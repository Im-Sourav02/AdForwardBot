"""Owner-only Setup flow (Settings > Setup) for linking the main user session and promoting workers."""

from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import Any
from uuid import uuid4

from pyrogram import Client, enums, errors, filters
from pyrogram.types import CallbackQuery, LinkPreviewOptions, Message

from bot.app import AppContext
from bot.handlers.common import require_admin_callback
from bot.state import UserFlowState
from bot.ui.menus import setup_promote_menu, setup_prompt_menu
from bot.ui.sender import answer_ui, edit_ui, reply_ui, send_ui
from bot.utils.flood import extract_wait_seconds, with_flood_wait
from bot.utils.fonts import esc, small_caps

log = logging.getLogger(__name__)

_MAX_CODE_RETRIES = 3
_MAX_2FA_RETRIES = 3
_SETUP_LOCK = asyncio.Lock()


def mask_phone(phone: str) -> str:
    """Mask phone number keeping country prefix and last 4 digits (e.g. +91**1234)."""
    cleaned = re.sub(r"[^\d+]", "", phone or "")
    digits = cleaned.lstrip("+")
    if len(digits) <= 4:
        return "+**" + digits
    prefix = ("+" + digits[:2]) if cleaned.startswith("+") else digits[:2]
    return f"{prefix}**{digits[-4:]}"


async def _delete_message_silently(msg: Message) -> None:
    """Immediately remove sensitive user messages (phone/code/2FA)."""
    try:
        await msg.delete()
    except Exception:
        pass


async def _cleanup_setup_prompts(ctx: AppContext, state: UserFlowState | None) -> None:
    """Delete bot prompt messages created during Setup."""
    if state is None:
        return
    pairs: list[tuple[int, int]] = list(state.data.get("bot_msg_ids") or [])
    by_chat: dict[int, list[int]] = {}
    for cid, mid in pairs:
        by_chat.setdefault(int(cid), []).append(int(mid))
    for cid, mids in by_chat.items():
        try:
            await ctx.manager.delete_messages(cid, mids)
        except Exception:
            pass


def _track_prompt(state: UserFlowState, chat_id: int, msg_id: int) -> None:
    tracked: list[tuple[int, int]] = state.data.setdefault("bot_msg_ids", [])
    pair = (int(chat_id), int(msg_id))
    if pair not in tracked:
        tracked.append(pair)


async def _send_tracked_prompt(
    ctx: AppContext,
    state: UserFlowState,
    chat_id: int,
    text: str,
    *,
    include_resend: bool = False,
) -> Message:
    prompt_text, markup = setup_prompt_menu(text, include_resend=include_resend)
    sent = await send_ui(ctx.manager, chat_id, prompt_text, reply_markup=markup)
    _track_prompt(state, int(sent.chat.id), int(sent.id))
    return sent


async def _setup_timeout_watcher(
    ctx: AppContext,
    uid: int,
    nonce: str,
    timeout_seconds: float,
) -> None:
    """Abort setup after 5 minutes, clean up client & bot prompts."""
    try:
        await asyncio.sleep(timeout_seconds)
        cur = await ctx.state.get(uid)
        if cur is None or not cur.flow.startswith("SETUP_") or cur.data.get("nonce") != nonce:
            return
        chat_id = int(cur.data.get("chat_id") or uid)
        await _cleanup_setup_prompts(ctx, cur)
        await ctx.state.clear(uid)
        await send_ui(ctx.manager, chat_id, "Setup timed out.")
    except asyncio.CancelledError:
        return


async def _verify_existing_main_session(ctx: AppContext, main_acc: dict[str, Any]) -> bool:
    """Verify an existing owner account via get_me; returns True if still valid."""
    uid = int(main_acc["user_id"])
    existing = ctx.user_sessions.get_owner_session()
    if existing is not None:
        try:
            me = await with_flood_wait(existing.get_me)
            if me is not None:
                return True
        except Exception:
            pass

    try:
        session_str = ctx.cipher.decrypt(main_acc["session_enc"])
    except Exception:
        return False

    tmp = Client(
        name=f"verify_main_{uid}_{int(time.time())}",
        api_id=ctx.config.api_id,
        api_hash=ctx.config.api_hash,
        session_string=session_str,
        in_memory=True,
        no_updates=True,
        sleep_threshold=0,
    )
    try:
        await with_flood_wait(tmp.start)
        me = await with_flood_wait(tmp.get_me)
        if me is None:
            return False
        await tmp.stop()
        await ctx.user_sessions.set_owner_session(int(me.id), session_str)
        return True
    except Exception:
        try:
            await tmp.stop()
        except Exception:
            pass
        return False


async def _transition_to_promote_step(
    ctx: AppContext,
    uid: int,
    chat_id: int,
    state: UserFlowState,
    *,
    edit_message: Any | None = None,
) -> None:
    """Transition setup state to Step 6 (Yes/No worker promotion)."""
    state.flow = "SETUP_PROMOTE_CONFIRM"
    if state.temp_client is not None:
        try:
            if getattr(state.temp_client, "is_connected", False):
                await state.temp_client.disconnect()
        except Exception:
            pass
        state.temp_client = None

    text, markup = setup_promote_menu()
    if edit_message is not None:
        await edit_ui(edit_message, text, reply_markup=markup)
        _track_prompt(state, int(edit_message.chat.id), int(edit_message.id))
    else:
        sent = await send_ui(ctx.manager, chat_id, text, reply_markup=markup)
        _track_prompt(state, int(sent.chat.id), int(sent.id))


async def start_userbot_login_flow(
    ctx: AppContext,
    uid: int,
    chat_id: int,
    *,
    edit_message: Any | None = None,
) -> tuple[bool, str]:
    """Start the shared phone -> spaced OTP -> 2FA login flow for a regular userbot (is_owner=False)."""
    async with _SETUP_LOCK:
        existing = await ctx.state.get(uid)
        if existing is not None and existing.flow.startswith("SETUP_"):
            return False, "A login or setup flow is already in progress."

        nonce = uuid4().hex
        timeout_s = float(ctx.config.setup_timeout_seconds)
        timeout_task = asyncio.create_task(
            _setup_timeout_watcher(ctx, uid, nonce, timeout_s),
            name=f"userbot_login_timeout_{uid}",
        )
        state = await ctx.state.set(
            uid,
            "SETUP_PHONE",
            data={
                "nonce": nonce,
                "expires_at": time.monotonic() + timeout_s,
                "chat_id": int(chat_id),
                "bot_msg_ids": [],
                "timeout_task": timeout_task,
                "login_mode": "userbot",
            },
        )

    prompt_text, markup = setup_prompt_menu(
        "<b>Add Userbot</b>\n\n"
        "Send the phone number with country code (e.g. <code>+91XXXXXXXXXX</code>)."
    )
    if edit_message is not None:
        await edit_ui(edit_message, prompt_text, reply_markup=markup)
        _track_prompt(state, int(edit_message.chat.id), int(edit_message.id))
    else:
        sent = await send_ui(ctx.manager, chat_id, prompt_text, reply_markup=markup)
        _track_prompt(state, int(sent.chat.id), int(sent.id))
    return True, "ok"


async def _finalize_main_login(
    ctx: AppContext,
    uid: int,
    chat_id: int,
    state: UserFlowState,
    tmp: Client,
) -> None:
    """Export, encrypt, and persist owner or regular userbot session."""
    session_str = await tmp.export_session_string()
    me = await with_flood_wait(tmp.get_me)
    try:
        await tmp.disconnect()
    except Exception:
        pass
    state.temp_client = None

    account_id = int(me.id)
    name = " ".join(p for p in [me.first_name, me.last_name] if p).strip() or f"User {account_id}"
    session_enc = ctx.cipher.encrypt(session_str)
    masked = state.data.get("phone_masked")
    login_mode = str(state.data.get("login_mode") or "owner")

    if login_mode == "userbot":
        existing_acc = await ctx.db.get_account(account_id)
        if existing_acc is not None and existing_acc.get("role") in ("userbot", "main"):
            await _cleanup_setup_prompts(ctx, state)
            await ctx.state.clear(uid)
            markup = InlineKeyboardMarkup([[btn("Userbots", "ub_list:0", style=ButtonStyle.PRIMARY), btn("Home", "m:home")]])
            await send_ui(
                ctx.manager,
                chat_id,
                f"<b>Already Added</b>\n\nUserbot <b>{esc(name)}</b> (<code>{account_id}</code>) is already logged in.",
                reply_markup=markup,
            )
            return

        await ctx.db.upsert_userbot_account(
            user_id=account_id,
            name=name,
            session_enc=session_enc,
            username=me.username,
            phone_masked=masked,
            is_owner=False,
        )
        await ctx.user_sessions.add_session(account_id, session_str)
        await _cleanup_setup_prompts(ctx, state)
        await ctx.state.clear(uid)
        markup = InlineKeyboardMarkup([[btn("Userbots", "ub_list:0", style=ButtonStyle.PRIMARY), btn("Home", "m:home")]])
        await send_ui(
            ctx.manager,
            chat_id,
            f"<b>Userbot Added</b>\n\nAccount: <b>{esc(name)}</b> (<code>{account_id}</code>)",
            reply_markup=markup,
        )
        return

    await ctx.db.upsert_main_account(
        user_id=account_id,
        name=name,
        session_enc=session_enc,
        username=me.username,
        phone_masked=masked,
    )
    await ctx.user_sessions.set_owner_session(account_id, session_str)
    await _transition_to_promote_step(ctx, uid, chat_id, state)


async def handle_setup_input(
    ctx: AppContext,
    message: Message,
    uid: int,
    state: UserFlowState,
) -> None:
    """Handle phone, spaced/unspaced OTP, and 2FA password inputs for Setup."""
    if uid != int(ctx.config.owner_id):
        await _delete_message_silently(message)
        await _cleanup_setup_prompts(ctx, state)
        await ctx.state.clear(uid)
        await reply_ui(message, "Only the owner can run Setup.")
        return

    chat_id = int(message.chat.id)
    expires_at = state.data.get("expires_at")
    if expires_at is not None and time.monotonic() > float(expires_at):
        await _delete_message_silently(message)
        await _cleanup_setup_prompts(ctx, state)
        await ctx.state.clear(uid)
        await send_ui(ctx.manager, chat_id, "Setup timed out.")
        return

    if state.flow == "SETUP_PHONE":
        raw_phone = (message.text or "").strip()
        await _delete_message_silently(message)

        normalized = re.sub(r"[\s\-()]", "", raw_phone)
        if not re.match(r"^\+\d{7,15}$", normalized):
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                "Invalid phone format. Send phone with country code (e.g. <code>+91XXXXXXXXXX</code>).",
            )
            return

        tmp = Client(
            name=f"setup_login_{uid}_{int(time.time())}",
            api_id=ctx.config.api_id,
            api_hash=ctx.config.api_hash,
            in_memory=True,
            no_updates=True,
            sleep_threshold=0,
        )
        try:
            await tmp.connect()
            sent_code = await tmp.send_code(normalized)
        except errors.PhoneNumberInvalid:
            try:
                await tmp.disconnect()
            except Exception:
                pass
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                "PHONE_NUMBER_INVALID. Please check the number and send it again with country code.",
            )
            return
        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
            wait_s = extract_wait_seconds(exc) or 60
            try:
                await tmp.disconnect()
            except Exception:
                pass
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                f"FloodWait: please wait <code>{wait_s}</code> seconds before trying again.",
            )
            return
        except Exception as exc:
            try:
                await tmp.disconnect()
            except Exception:
                pass
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                f"Could not send code ({esc(exc.__class__.__name__)}). Try again or cancel.",
            )
            return

        state.temp_client = tmp
        state.flow = "SETUP_CODE"
        state.data["phone"] = normalized
        state.data["phone_masked"] = mask_phone(normalized)
        state.data["phone_code_hash"] = sent_code.phone_code_hash
        state.data["code_attempts"] = 0

        await _send_tracked_prompt(
            ctx,
            state,
            chat_id,
            "<b>Enter Login Code</b>\n\n"
            "Send the login code <b>WITH SPACES</b> between digits (e.g. <code>1 2 3 4 5</code>) "
            "so Telegram does not invalidate it. Plain digits without spaces are also accepted.",
        )
        return

    if state.flow == "SETUP_CODE":
        raw_code = message.text or ""
        await _delete_message_silently(message)

        code = re.sub(r"\D", "", raw_code)
        raw_code = ""
        if not code:
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                "Please send the numeric login code (spaces allowed, e.g. <code>1 2 3 4 5</code>).",
            )
            return

        tmp = state.temp_client
        if tmp is None:
            await _cleanup_setup_prompts(ctx, state)
            await ctx.state.clear(uid)
            await send_ui(ctx.manager, chat_id, "Setup session lost. Please start Setup again.")
            return

        phone = state.data["phone"]
        phone_code_hash = state.data["phone_code_hash"]

        try:
            await tmp.sign_in(phone, phone_code_hash, code)
        except errors.SessionPasswordNeeded:
            state.flow = "SETUP_2FA"
            state.data["pwd_attempts"] = 0
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                "<b>2FA Password Required</b>\n\n"
                "Send your Two-Step Verification password. "
                "It will be deleted immediately and never stored.",
            )
            return
        except errors.PhoneCodeInvalid:
            attempts = int(state.data.get("code_attempts", 0)) + 1
            state.data["code_attempts"] = attempts
            if attempts >= _MAX_CODE_RETRIES:
                await _cleanup_setup_prompts(ctx, state)
                await ctx.state.clear(uid)
                await send_ui(ctx.manager, chat_id, "Too many invalid codes. Setup cancelled.")
                return
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                f"PHONE_CODE_INVALID ({attempts}/{_MAX_CODE_RETRIES}). Please try again.",
            )
            return
        except errors.PhoneCodeExpired:
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                "PHONE_CODE_EXPIRED. Tap Resend code to receive a fresh login code.",
                include_resend=True,
            )
            return
        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
            wait_s = extract_wait_seconds(exc) or 60
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                f"FloodWait: please wait <code>{wait_s}</code> seconds before retrying.",
            )
            return
        except Exception as exc:
            await _cleanup_setup_prompts(ctx, state)
            await ctx.state.clear(uid)
            await send_ui(ctx.manager, chat_id, f"Sign-in failed ({esc(exc.__class__.__name__)}). Setup aborted.")
            return
        finally:
            code = ""

        await _finalize_main_login(ctx, uid, chat_id, state, tmp)
        return

    if state.flow == "SETUP_2FA":
        password = message.text or ""
        await _delete_message_silently(message)

        tmp = state.temp_client
        if tmp is None:
            password = ""
            await _cleanup_setup_prompts(ctx, state)
            await ctx.state.clear(uid)
            await send_ui(ctx.manager, chat_id, "Setup session lost. Please start Setup again.")
            return

        try:
            await tmp.check_password(password)
        except errors.PasswordHashInvalid:
            attempts = int(state.data.get("pwd_attempts", 0)) + 1
            state.data["pwd_attempts"] = attempts
            if attempts >= _MAX_2FA_RETRIES:
                await _cleanup_setup_prompts(ctx, state)
                await ctx.state.clear(uid)
                await send_ui(ctx.manager, chat_id, "Too many invalid 2FA passwords. Setup cancelled.")
                return
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                f"PASSWORD_HASH_INVALID ({attempts}/{_MAX_2FA_RETRIES}). Try again.",
            )
            return
        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
            wait_s = extract_wait_seconds(exc) or 60
            await _send_tracked_prompt(
                ctx,
                state,
                chat_id,
                f"FloodWait: please wait <code>{wait_s}</code> seconds before retrying.",
            )
            return
        except Exception as exc:
            await _cleanup_setup_prompts(ctx, state)
            await ctx.state.clear(uid)
            await send_ui(ctx.manager, chat_id, f"2FA check failed ({esc(exc.__class__.__name__)}). Setup aborted.")
            return
        finally:
            password = ""

        await _finalize_main_login(ctx, uid, chat_id, state, tmp)


def register_setup_handlers(app: Client, ctx: AppContext) -> None:
    """Register Settings > Setup callbacks."""

    @app.on_callback_query(filters.regex(r"^set_setup$"))
    async def cb_setup_start(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can run Setup.", show_alert=True)
            return

        async with _SETUP_LOCK:
            existing = await ctx.state.get(uid)
            if existing is not None and existing.flow.startswith("SETUP_"):
                await answer_ui(query, "Setup is already in progress.", show_alert=True)
                return

            nonce = uuid4().hex
            timeout_s = float(ctx.config.setup_timeout_seconds)
            timeout_task = asyncio.create_task(
                _setup_timeout_watcher(ctx, uid, nonce, timeout_s),
                name=f"setup_timeout_{uid}",
            )
            state = await ctx.state.set(
                uid,
                "SETUP_CHECKING",
                data={
                    "nonce": nonce,
                    "expires_at": time.monotonic() + timeout_s,
                    "chat_id": int(query.message.chat.id),
                    "bot_msg_ids": [],
                    "timeout_task": timeout_task,
                    "login_mode": "owner",
                },
            )

        await answer_ui(query)

        # Step 1: check if a valid owner session already exists
        owner_acc = await ctx.db.get_owner_account()
        if owner_acc is not None and await _verify_existing_main_session(ctx, owner_acc):
            await _transition_to_promote_step(
                ctx,
                uid,
                int(query.message.chat.id),
                state,
                edit_message=query.message,
            )
            return

        # Step 2: Ask for phone number
        state.flow = "SETUP_PHONE"
        prompt_text, markup = setup_prompt_menu(
            "<b>Setup Main Session</b>\n\n"
            "Send the phone number with country code (e.g. <code>+91XXXXXXXXXX</code>)."
        )
        await edit_ui(query, prompt_text, reply_markup=markup)
        _track_prompt(state, int(query.message.chat.id), int(query.message.id))

    @app.on_callback_query(filters.regex(r"^setup_resend$"))
    async def cb_setup_resend(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can run Setup.", show_alert=True)
            return

        state = await ctx.state.get(uid)
        if state is None or state.flow != "SETUP_CODE" or state.temp_client is None:
            await answer_ui(query, "No active code request to resend.", show_alert=True)
            return

        phone = state.data["phone"]
        phone_code_hash = state.data["phone_code_hash"]
        try:
            sent = await state.temp_client.resend_code(phone, phone_code_hash)
            state.data["phone_code_hash"] = sent.phone_code_hash
            state.data["code_attempts"] = 0
            prompt_text, markup = setup_prompt_menu(
                "<b>Code Resent</b>\n\n"
                "Send the new login code <b>WITH SPACES</b> between digits (e.g. <code>1 2 3 4 5</code>)."
            )
            await edit_ui(query, prompt_text, reply_markup=markup)
            await answer_ui(query, "Code resent.")
        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
            wait_s = extract_wait_seconds(exc) or 60
            await answer_ui(query, f"FloodWait: wait {wait_s}s.", show_alert=True)
        except Exception as exc:
            await answer_ui(query, f"Failed to resend ({exc.__class__.__name__}).", show_alert=True)

    @app.on_callback_query(filters.regex(r"^setup_cancel$"))
    async def cb_setup_cancel(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can run Setup.", show_alert=True)
            return

        state = await ctx.state.get(uid)
        chat_id = int(query.message.chat.id)
        is_ub_login = bool(state and state.data.get("login_mode") == "userbot")
        await _cleanup_setup_prompts(ctx, state)
        await ctx.state.clear(uid)
        msg = "Login cancelled." if is_ub_login else "Setup cancelled."
        await answer_ui(query, msg)
        await send_ui(ctx.manager, chat_id, msg)

    @app.on_callback_query(filters.regex(r"^setup_promote_no$"))
    async def cb_setup_promote_no(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can run Setup.", show_alert=True)
            return

        state = await ctx.state.get(uid)
        chat_id = int(query.message.chat.id)
        await _cleanup_setup_prompts(ctx, state)
        await ctx.state.clear(uid)
        await answer_ui(query, "Done.")
        await send_ui(ctx.manager, chat_id, "Setup complete, skipped admin setup.")

    @app.on_callback_query(filters.regex(r"^setup_promote_yes$"))
    async def cb_setup_promote_yes(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        if uid != int(ctx.config.owner_id):
            await answer_ui(query, "Only the owner can run Setup.", show_alert=True)
            return

        state = await ctx.state.get(uid)
        chat_id = int(query.message.chat.id)
        await _cleanup_setup_prompts(ctx, state)
        await ctx.state.clear(uid)

        main_session = ctx.user_sessions.get_owner_session()
        if main_session is None:
            main_acc = await ctx.db.get_owner_account()
            if main_acc is not None and await _verify_existing_main_session(ctx, main_acc):
                main_session = ctx.user_sessions.get_owner_session()

        if main_session is None:
            await answer_ui(query, "Run Setup first", show_alert=True)
            await send_ui(
                ctx.manager,
                chat_id,
                "Run Setup first",
                reply_markup=InlineKeyboardMarkup([[btn("Home", "m:home")]]),
            )
            return

        bots = await ctx.db.list_bots(enabled_only=True)
        channels = await ctx.db.list_channels()
        total = len(bots) * len(channels)
        if total == 0:
            await answer_ui(query)
            await send_ui(
                ctx.manager,
                chat_id,
                "0 of 0 done (add enabled worker bots and destination channels first).",
            )
            return

        await answer_ui(query, "Starting promotions...")
        progress_msg = await send_ui(
            ctx.manager,
            chat_id,
            f"<b>Promoting Workers</b>\n\nProgress: <code>0 / {total}</code>",
        )

        done_count = 0
        processed = 0
        failures: list[str] = []
        last_edit_ts = 0.0
        last_edit_text = ""
        edit_interval = max(10.0, float(ctx.config.progress_edit_interval_seconds))

        async with ctx.promotion_guard():
            for ch in channels:
                cid = int(ch["channel_id"])
                ch_title = ch.get("title") or str(cid)
                for bot_doc in bots:
                    b_name = bot_doc.get("name") or f"Bot {bot_doc['bot_id']}"
                    ok, reason = await ctx.promoter.promote_bot_with_session(
                        main_session,
                        bot_doc,
                        cid,
                        session_role="owner",
                    )
                    processed += 1
                    if ok:
                        done_count += 1
                    else:
                        failures.append(f"• {esc(b_name)} in {esc(ch_title)}: {esc(reason or 'Failed')}")

                    now = time.monotonic()
                    rendered = small_caps(f"<b>Promoting Workers</b>\n\nProgress: <code>{processed} / {total}</code>")
                    if rendered != last_edit_text and (now - last_edit_ts >= edit_interval or processed == total):
                        try:
                            await with_flood_wait(
                                lambda t=rendered: progress_msg.edit_text(
                                    text=t,
                                    parse_mode=enums.ParseMode.HTML,
                                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                                ),
                                method="edit_text",
                                chat_id=int(progress_msg.chat.id),
                                bot_name="Manager",
                            )
                            last_edit_ts = now
                            last_edit_text = rendered
                        except Exception:
                            pass

                    await asyncio.sleep(0.5)

        lines = [f"<b>Worker Admin Setup Complete</b>\n\n<code>{done_count}</code> of <code>{total}</code> done"]
        if failures:
            lines.append("\n<b>Failed:</b>")
            lines.extend(failures[:25])
            if len(failures) > 25:
                lines.append(f"... and {len(failures) - 25} more.")

        await send_ui(ctx.manager, chat_id, "\n".join(lines))
