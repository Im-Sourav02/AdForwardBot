"""Post-completion Delete Menu and Retry Failed handlers."""

from __future__ import annotations

from typing import Any

from pyrogram import Client, filters
from pyrogram.types import CallbackQuery

from bot.app import AppContext
from bot.handlers.common import require_admin_callback
from bot.ui.menus import completion_delete_keyboard, delete_confirm_menu
from bot.ui.sender import answer_ui, edit_markup_ui, edit_ui, send_ui
from bot.utils.fonts import esc


async def _has_job_failures(ctx: AppContext, job_id: str) -> bool:
    counts = await ctx.db.get_job_chunk_counts(job_id)
    return counts.get("failed", 0) > 0 or counts.get("partial_failures", 0) > 0


async def _ensure_source_delete_allowed(ctx: AppContext, query: CallbackQuery, job: dict[str, Any]) -> bool:
    """Verify the sender configured for job has delete rights in source channel."""
    source_id = int(job["source"])
    has_rights = await ctx.deletion.check_source_delete_permission(
        source_id,
        sender=str(job.get("sender") or "bots"),
        account_id=job.get("account_id"),
        allow_owner_fallback=bool(job.get("is_restricted") or job.get("use_user_reader")),
    )
    if has_rights:
        return True
    source_label = str(job.get("source_title") or source_id)
    full_msg = (
        f"Cannot delete source messages: no worker or user account is admin with delete rights in "
        f"{esc(source_label)}. Use Settings > Config Workers to fix it, then press Confirm again."
    )
    alert_raw = (
        f"Cannot delete source messages: no worker or user account is admin with delete rights in "
        f"{source_label}. Use Settings > Config Workers to fix it, then press Confirm again."
    )
    if len(alert_raw) > 200:
        alert_raw = alert_raw[:197] + "..."
    await answer_ui(query, alert_raw, show_alert=True)
    await send_ui(ctx.manager, int(query.message.chat.id), full_msg)
    return False


def register_delete_handlers(app: Client, ctx: AppContext) -> None:
    """Register Delete Menu toggles, confirmation, execution, cancel, and retry handlers."""

    @app.on_callback_query(filters.regex(r"^dl:(d|m|s):([a-f0-9]+)$"))
    async def cb_toggle_delete_option(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        flag = query.matches[0].group(1)
        job_id = query.matches[0].group(2)
        field = {"d": "details", "m": "messages", "s": "source"}[flag]

        sel = await ctx.db.toggle_job_delete_selection(job_id, field)
        if sel is None:
            await answer_ui(query, "Job details no longer exist.", show_alert=True)
            return

        has_fail = await _has_job_failures(ctx, job_id)
        markup = completion_delete_keyboard(job_id, sel, has_fail)
        await edit_markup_ui(query, markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^dl:cf:([a-f0-9]+)$"))
    async def cb_delete_confirm_prompt(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        job = await ctx.db.get_job(job_id)
        if job is None:
            await answer_ui(query, "Job details no longer exist.", show_alert=True)
            return

        sel = job.get("delete_selection") or {}
        del_details = bool(sel.get("details", False))
        del_messages = bool(sel.get("messages", False))
        del_source = bool(sel.get("source", False))

        if not del_details and not del_messages and not del_source:
            await answer_ui(query, "Select at least one.", show_alert=True)
            return

        if del_source:
            allowed = await _ensure_source_delete_allowed(ctx, query, job)
            if not allowed:
                return

        summary = await ctx.deletion.summarize_deletion(job_id)
        text, markup = delete_confirm_menu(
            job_id=job_id,
            msg_count=summary.total_messages,
            channel_count=summary.total_channels,
            delete_messages=del_messages,
            delete_details=del_details,
            delete_source=del_source,
            source_count=len(summary.source_msg_ids),
            source_title=str(job.get("source_title") or job.get("source") or ""),
        )
        await edit_ui(query, text, reply_markup=markup)
        await answer_ui(query)

    @app.on_callback_query(filters.regex(r"^dl:yes:([a-f0-9]+)$"))
    async def cb_delete_execute(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        job = await ctx.db.get_job(job_id)
        if job is None:
            await answer_ui(query, "Job details already deleted.", show_alert=True)
            return

        sel = job.get("delete_selection") or {}
        if not sel.get("messages") and not sel.get("details") and not sel.get("source"):
            await answer_ui(query, "Select at least one.", show_alert=True)
            return

        if sel.get("source"):
            allowed = await _ensure_source_delete_allowed(ctx, query, job)
            if not allowed:
                return

        actor = await ctx.db.get_admin(uid)
        actor_name = (actor.get("name") or "").strip() if actor else ""
        actor_label = f"{actor_name} ({uid})" if actor_name else str(uid)

        await answer_ui(query, "Starting deletion...")
        res = await ctx.deletion.execute_deletion_full(
            job,
            query.message,
            actor_label=actor_label,
        )

        lines = ["<b>Deletion Complete</b>\n"]
        if sel.get("messages"):
            lines.append(f"Deleted forwarded messages: <code>{res.copied_deleted}</code>")
            if res.copied_failed > 0:
                lines.append(f"Failed forwarded deletions: <code>{res.copied_failed}</code>")
        if sel.get("source"):
            reason_suffix = f" ({esc(res.source_error)})" if res.source_error else ""
            lines.append(
                f"Source messages: Deleted <code>{res.source_deleted}</code> of <code>{res.source_total}</code>, "
                f"<code>{res.source_failed}</code> failed{reason_suffix}"
            )
        if res.details_deleted:
            lines.append("Forward details removed from database.")

        await edit_ui(query, "\n".join(lines))

    @app.on_callback_query(filters.regex(r"^dl:no:([a-f0-9]+)$"))
    async def cb_delete_cancel(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        await edit_ui(
            query,
            f"<b>Deletion Cancelled</b>\n\nJob <code>{job_id}</code> and its forwarded messages were kept.",
        )
        await answer_ui(query, "Cancelled.")

    @app.on_callback_query(filters.regex(r"^dl:rt:([a-f0-9]+)$"))
    async def cb_retry_failed(_client: Client, query: CallbackQuery) -> None:
        uid = await require_admin_callback(ctx, query)
        if uid is None:
            return
        job_id = query.matches[0].group(1)
        job = await ctx.db.get_job(job_id)
        if job is None:
            await answer_ui(query, "Job not found.", show_alert=True)
            return
        if job.get("status") == "running":
            await answer_ui(query, "Job is already running.", show_alert=True)
            return

        requeued = await ctx.db.prepare_retry_failed_chunks(job_id)
        if requeued == 0:
            await answer_ui(query, "No failed chunks to retry.", show_alert=True)
            return

        await ctx.forwarder.launch_job(job_id)
        await edit_ui(
            query,
            f"<b>Retrying Failed Messages</b>\n\n"
            f"Job ID: <code>{job_id}</code>\n"
            f"Re-queued chunks: <code>{requeued}</code>",
        )
        await answer_ui(query, "Retry started!")
