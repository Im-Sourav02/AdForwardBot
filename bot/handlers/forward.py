"""Forward wizard handlers (first link -> last link -> destinations -> mode -> Start)."""

from __future__ import annotations

from pyrogram import Client, filters
from pyrogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from bot.app import AppContext
from bot.handlers.common import require_admin_callback, require_admin_message
from bot.handlers.config_workers import _resolve_main_session
from bot.services.forwarder import estimate_job_eta_seconds, format_duration
from bot.state import UserFlowState
from bot.ui.buttons import btn
from bot.ui.menus import (
    cancel_flow_menu,
    completion_delete_keyboard,
    forward_cancel_confirm_menu,
    forward_channels_keyboard,
    forward_channels_menu,
    forward_mode_menu,
    forward_restricted_switch_menu,
    forward_sender_menu,
    forward_start_menu,
    start_menu,
)
from bot.ui.sender import answer_ui, edit_markup_ui, edit_ui, reply_ui
from bot.utils.fonts import esc
from bot.utils.links import parse_message_link


async def _compute_preview_eta_text(
    ctx: AppContext,
    *,
    first_id: int,
    last_id: int,
    dest_count: int,
    sender: str,
) -> str:
    workers = await ctx.db.list_bots(enabled_only=True) if sender == "bots" else []
    secs = estimate_job_eta_seconds(
        msg_count=abs(int(last_id) - int(first_id)) + 1,
        dest_count=max(1, dest_count),
        sender=sender,
        config=ctx.config,
        worker_count=max(1, len(workers)),
    )
    return format_duration(secs)


async def handle_forward_link_input(
    ctx: AppContext,
    message: Message,
    uid: int,
    state: UserFlowState,
) -> None:
    """Process FIRST and LAST message link inputs for the Forward wizard."""
    try:
        parsed = parse_message_link(message.text or "")
    except ValueError as exc:
        await reply_ui(message, esc(str(exc)))
        return

    sender = str(state.data.get("sender") or "bots")

    if state.flow == "FORWARD_FIRST_LINK":
        await ctx.state.set(
            uid,
            "FORWARD_LAST_LINK",
            data={
                "sender": sender,
                "first_ref": parsed.chat_ref,
                "first_id": parsed.message_id,
            },
        )
        _, markup = cancel_flow_menu("")
        await reply_ui(
            message,
            f"First message: <code>{parsed.message_id}</code>\n\n"
            "Now send the <b>LAST</b> message link from the same source channel.",
            reply_markup=markup,
        )
        return

    if state.flow == "FORWARD_LAST_LINK":
        first_ref = state.data["first_ref"]
        first_id = int(state.data["first_id"])
        last_ref = parsed.chat_ref
        last_id = parsed.message_id

        try:
            src_id_1, src_title, src_uname_1, is_restricted, use_user_reader = (
                await ctx.forwarder.inspect_source_details(first_ref)
            )
            src_id_2, _, _src_uname_2, is_restricted_2, use_user_reader_2 = (
                await ctx.forwarder.inspect_source_details(last_ref)
            )
        except ValueError as exc:
            await reply_ui(message, esc(str(exc)))
            return

        if src_id_1 != src_id_2:
            await reply_ui(
                message,
                "First and last message links belong to different channels! "
                "Please send the LAST message link from the same source channel.",
            )
            return

        channels = await ctx.db.list_channels()
        if not channels:
            await ctx.state.clear(uid)
            await reply_ui(message, "No destination channels saved. Add destination channels first.")
            return

        is_res = is_restricted or is_restricted_2
        user_reader = use_user_reader or use_user_reader_2
        low_id, high_id = min(first_id, last_id), max(first_id, last_id)

        if sender == "bots" and is_res:
            await ctx.state.set(
                uid,
                "FORWARD_RESTRICTED_SWITCH",
                data={
                    "sender": "bots",
                    "source": src_id_1,
                    "source_title": src_title,
                    "source_username": src_uname_1,
                    "first_id": low_id,
                    "last_id": high_id,
                    "is_restricted": True,
                    "use_user_reader": True,
                    "selected_ids": set(),
                    "mode": None,
                },
            )
            text, markup = forward_restricted_switch_menu(src_title)
            await reply_ui(message, text, reply_markup=markup)
            return

        await ctx.state.set(
            uid,
            "FORWARD_SELECT_CHANNELS",
            data={
                "sender": sender,
                "source": src_id_1,
                "source_title": src_title,
                "source_username": src_uname_1,
                "first_id": low_id,
                "last_id": high_id,
                "is_restricted": is_res,
                "use_user_reader": user_reader,
                "selected_ids": set(),
                "mode": None,
            },
        )
        text, markup = forward_channels_menu(
            source_title=src_title,
            first_id=low_id,
            last_id=high_id,
            channels=channels,
            selected_ids=set(),
        )
        await reply_ui(message, text, reply_markup=markup)


def register_forward_handlers(app: Client, ctx: AppContext) -> None:
    """Register Forward wizard commands, inline callbacks, and running-job Cancel handlers."""

    @app.on_message(filters.private & filters.command("forward"), group=0)
    async def cmd_forward(_client: Client, message: Message) -> None:
        uid = await require_admin_message(ctx, message)
        if uid is None:
            return
        channels = await ctx.db.list_channels()
        if not channels:
            await reply_ui(message, "Add at least one destination channel first.")
            return
        await ctx.state.set(uid, "FORWARD_SELECT_SENDER")
        text, markup = forward_sender_menu()
        await reply_ui(message, text, reply_markup=markup)

    @app.on_callback_query(filters.regex(r"^m:fwd$"))
    async def cb_forward_start(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        channels = await ctx.db.list_channels()
        if not channels:
            await answer_ui(query, "Add at least one destination channel first.", show_alert=True)
            return
        await ctx.state.set(uid, "FORWARD_SELECT_SENDER")
        text, markup = forward_sender_menu()
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^fw_sender:(bots|userbot)$"))
    async def cb_forward_pick_sender(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        sender = query.matches[0].group(1)
        channels = await ctx.db.list_channels()
        if not channels:
            await answer_ui(query, "Add at least one destination channel first.", show_alert=True)
            return
        if sender == "userbot":
            main_session = await _resolve_main_session(ctx)
            if main_session is None:
                await answer_ui(query, "Run Setup first", show_alert=True)
                await edit_ui(
                    query,
                    "Run Setup first",
                    reply_markup=InlineKeyboardMarkup([[btn("Back", "m:fwd")], [btn("Home", "m:home")]]),
                )
                return

        await ctx.state.set(uid, "FORWARD_FIRST_LINK", data={"sender": sender})
        text, markup = cancel_flow_menu(
            "<b>Forward Setup</b>\n\n"
            "Send the <b>FIRST</b> message link from the source channel "
            "(e.g. https://t.me/channel/1 or https://t.me/c/123456789/1)."
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^fw_switch_userbot$"))
    async def cb_forward_switch_userbot(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or "source" not in state.data:
            await answer_ui(query, "Forward setup expired.", show_alert=True)
            return
        main_session = await _resolve_main_session(ctx)
        if main_session is None:
            await answer_ui(query, "Run Setup first", show_alert=True)
            await edit_ui(
                query,
                "Run Setup first",
                reply_markup=InlineKeyboardMarkup([[btn("Cancel", "fw:x", style=ButtonStyle.DANGER)]]),
            )
            return

        state.data["sender"] = "userbot"
        state.flow = "FORWARD_SELECT_CHANNELS"
        state.data["selected_ids"] = set()
        channels = await ctx.db.list_channels()
        text, markup = forward_channels_menu(
            source_title=state.data["source_title"],
            first_id=state.data["first_id"],
            last_id=state.data["last_id"],
            channels=channels,
            selected_ids=set(),
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Switched to Userbot.")

    @app.on_callback_query(filters.regex(r"^fw:ch:(-?\d+)$"))
    async def cb_forward_toggle_dest(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or state.flow != "FORWARD_SELECT_CHANNELS":
            await answer_ui(query, "Forward setup expired. Please start again.", show_alert=True)
            return

        cid = int(query.matches[0].group(1))
        selected: set[int] = state.data.setdefault("selected_ids", set())
        if cid in selected:
            selected.remove(cid)
        else:
            selected.add(cid)

        channels = await ctx.db.list_channels()
        markup = forward_channels_keyboard(channels, selected)
        await edit_markup_ui(query, markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^fw:all$"))
    async def cb_forward_select_all(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or state.flow != "FORWARD_SELECT_CHANNELS":
            await answer_ui(query, "Forward setup expired. Please start again.", show_alert=True)
            return

        channels = await ctx.db.list_channels()
        all_ids = {int(c["channel_id"]) for c in channels}
        selected: set[int] = state.data.setdefault("selected_ids", set())
        if selected == all_ids:
            selected.clear()
        else:
            selected.clear()
            selected.update(all_ids)

        markup = forward_channels_keyboard(channels, selected)
        await edit_markup_ui(query, markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^fw:next$"))
    async def cb_forward_next(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or state.flow != "FORWARD_SELECT_CHANNELS":
            await answer_ui(query, "Forward setup expired.", show_alert=True)
            return

        selected: set[int] = state.data.get("selected_ids") or set()
        if not selected:
            await answer_ui(query, "Select at least one destination.", show_alert=True)
            return

        sender = str(state.data.get("sender") or "bots")
        if sender == "userbot":
            state.data["mode"] = "userbot"
            state.flow = "FORWARD_CONFIRM"
            selected_ids = sorted(selected)
            dest_docs = await ctx.db.get_channels_by_ids(selected_ids)
            dest_titles = [d.get("title") or str(d["channel_id"]) for d in dest_docs]
            settings = await ctx.db.get_settings()
            eta_text = await _compute_preview_eta_text(
                ctx,
                first_id=state.data["first_id"],
                last_id=state.data["last_id"],
                dest_count=len(selected_ids),
                sender="userbot",
            )
            text, markup = forward_start_menu(
                source_title=state.data["source_title"],
                first_id=state.data["first_id"],
                last_id=state.data["last_id"],
                dest_titles=dest_titles,
                mode="userbot",
                caption=settings.get("caption"),
                is_restricted=bool(state.data.get("is_restricted")),
                sender="userbot",
                eta_text=eta_text,
            )
            await edit_ui(query, text, reply_markup=markup)
            await answer_ui(query)
            return

        state.flow = "FORWARD_SELECT_MODE"
        text, markup = forward_mode_menu(
            source_title=state.data["source_title"],
            dest_count=len(selected),
            is_restricted=bool(state.data.get("is_restricted")),
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^fw:back:ch$"))
    async def cb_forward_back_channels(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or "source" not in state.data:
            await answer_ui(query, "Forward setup expired.", show_alert=True)
            return
        state.flow = "FORWARD_SELECT_CHANNELS"
        channels = await ctx.db.list_channels()
        text, markup = forward_channels_menu(
            source_title=state.data["source_title"],
            first_id=state.data["first_id"],
            last_id=state.data["last_id"],
            channels=channels,
            selected_ids=state.data.get("selected_ids") or set(),
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^fw:m:(o|f)$"))
    async def cb_forward_pick_mode(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or "source" not in state.data:
            await answer_ui(query, "Forward setup expired.", show_alert=True)
            return

        mode = "ordered" if query.matches[0].group(1) == "o" else "fast"
        state.data["mode"] = mode
        state.flow = "FORWARD_CONFIRM"

        selected_ids = sorted(state.data.get("selected_ids") or [])
        dest_docs = await ctx.db.get_channels_by_ids(selected_ids)
        dest_titles = [d.get("title") or str(d["channel_id"]) for d in dest_docs]
        settings = await ctx.db.get_settings()
        sender = str(state.data.get("sender") or "bots")
        eta_text = await _compute_preview_eta_text(
            ctx,
            first_id=state.data["first_id"],
            last_id=state.data["last_id"],
            dest_count=len(selected_ids),
            sender=sender,
        )

        text, markup = forward_start_menu(
            source_title=state.data["source_title"],
            first_id=state.data["first_id"],
            last_id=state.data["last_id"],
            dest_titles=dest_titles,
            mode=mode,
            caption=settings.get("caption"),
            is_restricted=bool(state.data.get("is_restricted")),
            sender=sender,
            eta_text=eta_text,
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^fw:back:m$"))
    async def cb_forward_back_mode(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or "source" not in state.data:
            await answer_ui(query, "Forward setup expired.", show_alert=True)
            return
        state.flow = "FORWARD_SELECT_MODE"
        selected = state.data.get("selected_ids") or set()
        text, markup = forward_mode_menu(
            source_title=state.data["source_title"],
            dest_count=len(selected),
            is_restricted=bool(state.data.get("is_restricted")),
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^fw:go$"))
    async def cb_forward_launch(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        state = await ctx.state.get(uid)
        if state is None or state.flow != "FORWARD_CONFIRM":
            await answer_ui(query, "Forward setup expired.", show_alert=True)
            return

        data = dict(state.data)
        sender = str(data.get("sender") or "bots")
        is_restricted = bool(data.get("is_restricted"))
        use_user_reader = bool(data.get("use_user_reader"))

        if sender == "userbot":
            if await _resolve_main_session(ctx) is None:
                await answer_ui(query, "Run Setup first", show_alert=True)
                return
        elif is_restricted or use_user_reader:
            if ctx.user_sessions.get_primary_session() is None:
                await answer_ui(
                    query,
                    "This source requires a logged-in user session. Add an account first.",
                    show_alert=True,
                )
                return
        else:
            enabled_bots = [
                b for b in await ctx.db.list_bots(enabled_only=True)
                if ctx.worker_pool.get_client(int(b["bot_id"])) is not None
            ]
            if not enabled_bots:
                await answer_ui(
                    query,
                    "No enabled worker bots available. Add/enable a worker bot in Settings > Bots.",
                    show_alert=True,
                )
                return

        selected_ids = sorted(data.get("selected_ids") or [])
        await ctx.state.clear(uid)

        job, started_now = await ctx.forwarder.enqueue_or_start_job(
            owner_id=uid,
            source=int(data["source"]),
            source_title=str(data["source_title"]),
            source_username=str(data.get("source_username") or ""),
            first_id=int(data["first_id"]),
            last_id=int(data["last_id"]),
            destinations=selected_ids,
            mode=str(data.get("mode") or ("userbot" if sender == "userbot" else "fast")),
            is_restricted=is_restricted,
            use_user_reader=use_user_reader,
            completion_chat_id=int(query.message.chat.id),
            sender=sender,
        )

        if started_now:
            text, markup = ctx.forwarder.build_started_message(job)
            await edit_ui(query, text, reply_markup=markup)
            await ctx.db.set_job_start_message(
                job["job_id"],
                int(query.message.chat.id),
                int(query.message.id),
            )
            await answer_ui(query, "Job started!")
        else:
            pos = int(job.get("position") or 1)
            await edit_ui(
                query,
                f"<b>Added to Queue</b>\n\n"
                f"Added to queue, position <code>{pos}</code>\n"
                f"Job ID: <code>{job['job_id']}</code>",
            )
            await answer_ui(query, f"Added to queue, position {pos}")

    @app.on_callback_query(filters.regex(r"^fw_cancel:([a-f0-9]+)$"))
    async def cb_forward_cancel_ask(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        job = await ctx.db.get_job(job_id)
        if job is None or job.get("status") != "running":
            await edit_markup_ui(query, None)
            await answer_ui(query, "Job is no longer running.", show_alert=True)
            return
        text, markup = forward_cancel_confirm_menu(job)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^fw_cancel_no:([a-f0-9]+)$"))
    async def cb_forward_cancel_abort(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        job = await ctx.db.get_job(job_id)
        if job is None or job.get("status") != "running":
            await edit_markup_ui(query, None)
            await answer_ui(query, "Job already finished.")
            return
        text, markup = ctx.forwarder.build_started_message(job)
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Continuing job.")

    @app.on_callback_query(filters.regex(r"^fw_cancel_yes:([a-f0-9]+)$"))
    async def cb_forward_cancel_confirm(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        actor = await ctx.db.get_admin(uid)
        actor_name = (actor.get("name") or "").strip() if actor else ""
        actor_label = f"{actor_name} ({uid})" if actor_name else str(uid)

        await answer_ui(query, "Cancelling job...")
        job, forwarded, expected, has_failures = await ctx.forwarder.cancel_running_job(
            job_id,
            actor_label,
        )
        if job is None:
            await edit_markup_ui(query, None)
            await answer_ui(query, "Job is no longer running.", show_alert=True)
            return

        sel = job.get("delete_selection") or {"details": False, "messages": False, "source": False}
        text = (
            f"<b>Cancelled: {forwarded} of {expected} forwarded</b>\n\n"
            f"Job ID: <code>{job_id}</code>\n"
            f"Source: <b>{esc(job.get('source_title') or str(job['source']))}</b>\n\n"
            "Select the things you want to delete"
        )
        markup = completion_delete_keyboard(job_id, sel, has_failures)
        await edit_ui(query, text, reply_markup=markup)
        await ctx.db.set_job_completion_message(
            job_id,
            int(query.message.chat.id),
            int(query.message.id),
        )

    @app.on_callback_query(filters.regex(r"^fw:x$"))
    async def cb_forward_cancel(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        await ctx.state.clear(uid)
        text, markup = start_menu()
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query, "Forward cancelled.")
